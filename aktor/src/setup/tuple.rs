use super::arguments::{Earlier, Select};
use super::*;
use crate::AktorFailureInput;

type Launched<G, P, E> = Result<group::Launched<G, P, E>, StartFailure<E>>;

fn pair<G: AktorSetupGroup, P, Q, E: 'static, F: 'static>(
    context: AktorStartContext<G>,
    first_name: String,
    second_name: String,
    first: impl FnOnce(AktorStartContext<G>) -> Launched<G, P, E>,
    second: impl FnOnce(AktorStartContext<G>, &P, &[crate::ActorId]) -> Launched<G, Q, F>,
    closed: impl FnOnce(&str, &G) -> Q,
) -> Launched<G, (P, Q), AktorBranch<E, F>> {
    let mut first_context = context.clone();
    first_context.group.track_member();
    let first_kill = first_context.group.killswitch(GroupCreation);
    let (handle, first_ready, mut owners) = match first(first_context) {
        Ok((handle, ready, owners)) => (
            handle,
            G::observe_ready(ready, first_kill.clone(), first_name),
            owners,
        ),
        Err(mut failure) => {
            group::identify::<G, _>(&first_kill, first_name, &mut failure);
            return Err(LaunchError::project(failure, |init| {
                init.map(AktorBranch::First)
            }));
        }
    };

    let mut second_context = context;
    second_context.group.track_member();
    let second_kill = second_context.group.killswitch(GroupCreation);
    let second_group = second_context.group.registration();
    let (next, second_ready, rest) = match second(second_context, &handle, &owners) {
        Ok((handle, ready, owners)) => (
            handle,
            G::observe_ready(ready, second_kill.clone(), second_name),
            owners,
        ),
        Err(mut failure) => {
            group::identify::<G, _>(&second_kill, second_name.clone(), &mut failure);
            if failure.top.init.is_some() {
                return Err(LaunchError::project(failure, |init| {
                    init.map(AktorBranch::Second)
                }));
            }

            (
                closed(&second_name, &second_group),
                G::failed_ready(LaunchError::project(failure, |_| None)),
                Vec::new(),
            )
        }
    };

    owners.extend(rest);
    Ok((
        (handle, next),
        G::pair(first_ready, second_ready, first_kill, second_kill),
        owners,
    ))
}

fn validate_members<'a, const N: usize>(
    members: [Result<(), InvalidMember<'a>>; N],
) -> Result<(), InvalidMember<'a>> {
    members.into_iter().collect()
}

fn project<O, A, B>(
    result: Result<O, StartFailure<A>>,
    branch: impl FnOnce(A) -> B,
) -> Result<O, StartFailure<B>> {
    match result {
        Ok(opened) => Ok(opened),
        Err(failure) => Err(LaunchError::project(failure, |init| init.map(branch))),
    }
}

fn begin_member<Path, A: Launch<Path>>(
    setup: &A,
    group: &mut A::Group,
) -> ErResult<(), AktorStartReason> {
    let result = A::begin(setup, GroupCreation, group);
    if let Err(cause) = &result {
        let kill = group.killswitch(GroupCreation);
        if A::Group::startup_id(&kill).is_none() {
            A::Group::fail_startup(
                &kill,
                AktorFailureInput::from_tree(
                    crate::AktorFailureSource::GroupDriver.er_save("startup", cause.er_snapshot()),
                ),
            );
        }
    }
    result
}

macro_rules! nested {
    ($last:ident) => { $last };
    ($first:ident, $($rest:ident),+) => { ($first, nested!($($rest),+)) };
}

macro_rules! branch {
    ($error:expr, $first:ident) => {
        AktorBranch::$first($error)
    };
    ($error:expr, $first:ident, $last:ident) => {
        match $error {
            AktorBranch::First(error) => AktorBranch::$first(error),
            AktorBranch::Second(error) => AktorBranch::$last(error),
            AktorBranch::Third(never)
            | AktorBranch::Fourth(never)
            | AktorBranch::Fifth(never)
            | AktorBranch::Sixth(never)
            | AktorBranch::Seventh(never)
            | AktorBranch::Eighth(never) => match never {},
        }
    };
    ($error:expr, $first:ident, $($rest:ident),+) => {
        match $error {
            AktorBranch::First(error) => AktorBranch::$first(error),
            AktorBranch::Second(error) => branch!(error, $($rest),+),
            AktorBranch::Third(never)
            | AktorBranch::Fourth(never)
            | AktorBranch::Fifth(never)
            | AktorBranch::Sixth(never)
            | AktorBranch::Seventh(never)
            | AktorBranch::Eighth(never) => match never {},
        }
    };
}

// Register in tuple order so the dependent ends first even when it starts late.
macro_rules! launch {
    ($context:ident, $previous:expr, $shape:ty; $a:ident $value:ident) => {
        {
            let mut context = $context;
            let inputs = <$a::Inputs as Select<$shape, _>>::select($previous, &mut context.prerequisites);
            $value.launch(context, inputs)
        }
    };
    ($context:ident, $previous:expr, $shape:ty; $a:ident $value:ident, $b:ident $next:ident $(, $rest:ident $tail:ident)*) => {{
        let previous: <$shape as Earlier>::View<'_> = $previous;
        pair(
            $context,
            String::from($value.actor_name(GroupCreation)),
            String::from($next.actor_name(GroupCreation)),
            |context| launch!(context, previous, $shape; $a $value),
            |context, handle, owners| launch!(context, ((handle, $a::dependency, owners), previous), ($a, $shape); $b $next $(, $rest $tail)*),
            |name, group| closed!(name, group; $b $(, $rest)*),
        )
    }};
}

macro_rules! closed {
    ($name:ident, $group:ident; $a:ident) => { $a::closed(GroupCreation, $name, $group) };
    ($name:ident, $group:ident; $a:ident, $($rest:ident),+) => {
        ($a::closed(GroupCreation, $name, $group), closed!($name, $group; $($rest),+))
    };
}

macro_rules! tuple {
    ($first:ident: $first_value:ident: $first_case:ident $first_path:ident, $($type:ident: $value:ident: $case:ident $path:ident $indices:ident $index:tt [$previous:ty]),*) => {
        impl<$first: MainMembers, $($type: MainMembers),*> MainMembers for ($first, $($type,)*) {}

        impl<$first: Member, $($type: Member<Group = $first::Group>),*>
            Member for ($first, $($type,)*)
        {
            type Inputs = ();

            type Dependency = ($first::Dependency, $($type::Dependency,)*);
            type Membership = ($first::Membership, $($type::Membership,)*);
            type Group = $first::Group;
            type Error = AktorBranch<$first::Error, $($type::Error),*>;
            type Handles = ($first::Handles, $($type::Handles,)*);
            type Opened = ($first::Opened, $($type::Opened,)*);
            type Pending = ($first::Pending, $($type::Pending,)*);
        }

        impl<$first_path, $first: Launch<$first_path>, $($path, $indices, $type: Launch<$path, Group = $first::Group>),*>
            Launch<($first_path, $(($path, $indices),)*)> for ($first, $($type,)*)
        where $first::Inputs: Select<(), ()>, $($type::Inputs: Select<$previous, $indices>,)*
        {
            fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
                let ($first_value, $($value,)*) = self;
                validate_members([$first_value.validate(GroupCreation), $($value.validate(GroupCreation)),*])
            }

            fn needs_tokio_group(&self, _: GroupCreation) -> bool {
                let ($first_value, $($value,)*) = self;
                $first_value.needs_tokio_group(GroupCreation) $(|| $value.needs_tokio_group(GroupCreation))*
            }

            fn actor_name(&self, _: GroupCreation) -> &str {
                self.0.actor_name(GroupCreation)
            }

            fn dependency(_: GroupCreation, pending: &<Self as Member>::Pending) -> <Self as Member>::Dependency {
                let ($first_value, $($value,)*) = pending;
                ($first::dependency(GroupCreation, $first_value), $($type::dependency(GroupCreation, $value),)*)
            }

            fn opened(_: GroupCreation, handles: <Self as Member>::Pending) -> crate::setup::group::OpenResult<Self> {
                let ($first_value, $($value,)*) = handles;
                let $first_value = project($first::opened(GroupCreation, $first_value), AktorBranch::$first_case)?;
                $(let $value = project($type::opened(GroupCreation, $value), AktorBranch::$case)?;)*
                Ok((($first_value.0, $($value.0,)*), ($first_value.1, $($value.1,)*)))
            }

            #[cfg(feature = "std")]
            fn discard_opened(group: &$first::Group, (handles, values): (Self::Handles, Self::Opened)) {
                // Dropping the whole tuple would abort on a second panic.
                $first::discard_opened(group, (handles.0, values.0));
                $($type::discard_opened(group, (handles.$index, values.$index));)*
            }

            fn begin(&self, _: GroupCreation, group: &mut $first::Group) -> ErResult<(), AktorStartReason> {
                let ($first_value, $($value,)*) = self;

                $(if $value.needs_tokio_group(GroupCreation) {
                    return begin_member($value, group);
                })*

                begin_member($first_value, group)
            }

            fn closed(_: GroupCreation, name: &str, group: &$first::Group) -> <Self as Member>::Pending {
                ($first::closed(GroupCreation, name, group), $($type::closed(GroupCreation, name, group),)*)
            }

            fn launch(self, context: AktorStartContext<$first::Group>, (): ()) -> AktorLaunch<Self> {
                let ($first_value, $($value,)*) = self;
                let flat = |error| branch!(error, $first_case $(, $case)*);

                let (nested!($first_value $(, $value)*), ready, owners) =
                    match launch!(context, (), (); $first $first_value $(, $type $value)*) {
                        Ok(launched) => launched,
                        Err(error) => return Err(LaunchError::project(error, |init| init.map(flat))),
                    };

                Ok((
                    ($first_value, $($value,)*),
                    $first::Group::map_ready(ready, flat),
                    owners,
                ))
            }
        }
    };
}

macro_rules! tuples {
    ([$($members:tt)*] $shape:ty; $ty:ident $value:ident $case:ident $path:ident $indices:ident $index:tt $(, $rest:ident $tail:ident $variant:ident $next_path:ident $next_indices:ident $next_index:tt)*) => {
        tuple!($($members)*, $ty: $value: $case $path $indices $index [$shape]);
        tuples!([$($members)*, $ty: $value: $case $path $indices $index [$shape]] ($ty, $shape); $($rest $tail $variant $next_path $next_indices $next_index),*);
    };
    ([$($members:tt)*] $shape:ty;) => {};
}

tuple!(A: a: First PA,);
tuples!([A: a: First PA] (A, ()); B b Second PB IB 1, C c Third PC IC 2, D d Fourth PD ID 3, E e Fifth PE IE 4, F f Sixth PF IF 5, G g Seventh PG IG 6, H h Eighth PH IH 7);
