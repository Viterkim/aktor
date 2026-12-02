use super::*;
use crate::local;
use crate::setup::arguments::CallStart;
use crate::setup::arguments::LocalStart;
use kind::BevyLocal;
#[cfg(target_family = "wasm")]
use local::clock::Browser as Clock;
#[cfg(not(target_family = "wasm"))]
use local::clock::Std as Clock;

impl<'pool, S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, BevyLocal<'pool>, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<BevyLocal<'pool> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<BevyLocal<'pool> as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Error = E;
    type Handles = local::Handle<S, (), Clock, End::Error>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<'pool, S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, BevyLocal<'pool>, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<BevyLocal<'pool> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<BevyLocal<'pool> as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        &self.name
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        pending.clone()
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((handle, ()))
    }

    fn begin(
        &self,
        _: GroupCreation,
        group: &mut crate::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        begin(group)
    }

    fn closed(
        _: GroupCreation,
        name: &str,
        group: &crate::AktorGroup,
    ) -> <Self as Member>::Handles {
        super::local::closed_local_handle(name, group, crate::AktorExecution::BevyLocal)
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<Self> {
        let id = context.group.killswitch().actor_id();
        let this = pair_start!(
            self,
            inputs,
            context,
            local_call,
            crate::setup::impls::pair_start,
            EM
        );

        let executor = this.kind.executor;
        let spawn = move |future| executor.spawn_local(future).detach();

        let completion = crate::group::shutdown::wait_rollback(&context.group.killswitch());
        let (handle, ready) =
            super::local::launch_local::<_, _, _, Clock, _, _, _>(this, context, spawn, |every| {
                use local::clock::AktorGroupClock;
                Clock::wait(Clock::deadline(every))
            })?;

        Ok((
            handle,
            Box::pin(super::local::readiness(ready, completion)),
            alloc::vec![id],
        ))
    }
}

impl<'pool, S, Args: 'static + Send, Start, Fut, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, kind::BevyTask<'pool>, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<
            <kind::BevyTask<'pool> as crate::setup::AktorMode>::Each<S>,
        >,
    After: crate::setup::closures::EachHook<
            <kind::BevyTask<'pool> as crate::setup::AktorMode>::Each<S>,
        >,
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Error = E;
    type Handles = crate::AktorTask<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<'pool, S, Args: 'static + Send, Start, Fut, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, kind::BevyTask<'pool>, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<
            <kind::BevyTask<'pool> as crate::setup::AktorMode>::Each<S>,
        >,
    After: crate::setup::closures::EachHook<
            <kind::BevyTask<'pool> as crate::setup::AktorMode>::Each<S>,
        >,
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + Send + 'static,
    E: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        &self.name
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        pending.clone()
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((handle, ()))
    }

    fn begin(
        &self,
        _: GroupCreation,
        group: &mut crate::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        begin(group)
    }

    fn closed(
        _: GroupCreation,
        #[cfg(aktor_dedicated)] name: &str,
        #[cfg(not(aktor_dedicated))] _: &str,
        group: &crate::AktorGroup,
    ) -> <Self as Member>::Handles {
        crate::AktorTask::closed_handle(
            #[cfg(aktor_dedicated)]
            name,
            group.killswitch(),
        )
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<Self> {
        let id = context.group.killswitch().actor_id();
        let this = pair_start!(
            self,
            inputs,
            context,
            call,
            crate::setup::impls::pair_start_fn,
            EM
        );

        let executor = this.kind.executor;

        let (handle, started) = crate::task::start_sync_on(
            this.kind.stuck,
            this,
            &mut context.group,
            CLOCK,
            |future| {
                let (send, joined) = tokio::sync::oneshot::channel();
                executor
                    .spawn(async move {
                        future.run().await;
                        // The group may have reached its deadline.
                        let _ = send.send(());
                    })
                    .detach();
                crate::serve::TaskJoin::Bevy(joined)
            },
        )?;

        Ok((
            handle,
            crate::task::ready(started, context.group),
            alloc::vec![id],
        ))
    }
}

#[cfg(not(target_family = "wasm"))]
const CLOCK: crate::serve::Clock = crate::serve::Clock::Std;
#[cfg(target_family = "wasm")]
const CLOCK: crate::serve::Clock = crate::serve::Clock::Browser;

fn begin(group: &mut crate::AktorGroup) -> ErResult<(), AktorStartReason> {
    #[cfg(not(target_family = "wasm"))]
    let started = group.start_standard();
    #[cfg(target_family = "wasm")]
    let started = group.start();

    started.er_with(|error| error.start_reason())
}
