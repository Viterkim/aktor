use super::*;
use crate::dispatch::{Described, Exported};
#[cfg(aktor_remote_server)]
use crate::message::AktorDeliveryOutcome::{self, MayHaveRun, NeverRan};
#[cfg(any(aktor_remote_server, aktor_worker_server))]
use crate::message::LocalFuture;
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
use alloc::borrow::Cow;
#[cfg(aktor_worker_server)]
use alloc::collections::BTreeMap;
#[cfg(any(aktor_remote_server, aktor_worker_server))]
use core::any::{Any, type_name};
use core::{any::TypeId, marker::PhantomData};
#[cfg(all(test, aktor_remote_server))]
use er::*;

#[derive(Clone, Debug)]
pub struct Registration(pub fn() -> Option<Registered>);
#[cfg(not(target_family = "wasm"))]
inventory::collect!(Registration);

#[cfg(any(aktor_remote_server, aktor_worker_server))]
type Run = for<'a> fn(
    &'a mut dyn Any,
    Payload<'static>,
) -> LocalFuture<'a, ErResult<Encoded, WorkerCause>>;
#[cfg(all(feature = "testing", aktor_remote_server))]
type MockRun = for<'a> fn(
    &'a mut crate::testing::Handlers,
    Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerCause>>;

pub struct Registered {
    name: &'static str,
    arguments: &'static [&'static str],
    state: TypeId,
    role: TypeId,
    codec: &'static str,
    hash: fn() -> u64,
    #[cfg(aktor_worker_server)]
    state_name: fn() -> &'static str,
    #[cfg(aktor_remote)]
    remote: bool,
    #[cfg(any(aktor_remote_server, aktor_worker_server))]
    run: Run,
    #[cfg(all(feature = "testing", aktor_remote_server))]
    mock: MockRun,
}
impl Registered {
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn call(&self) -> String {
        format!("{}({})", self.name, self.arguments.join(", "))
    }

    fn signature(&self) -> String {
        format!("{}: {:016x}{}", self.call(), (self.hash)(), self.codec)
    }
}

#[cfg(any(aktor_remote_server, aktor_browser_workers))]
pub fn difference<'a>(
    call: &str,
    mut theirs: impl Iterator<Item = Cow<'a, str>>,
    place: &str,
) -> String {
    fn name(call: &str) -> &str {
        call.rsplit_once('(').map_or(call, |(name, _)| name)
    }

    match theirs.find(|there| name(there) == name(call)) {
        Some(there) if there == call => {
            format!("`{call}` takes or returns other types {place}")
        }
        Some(there) => format!("`{call}` is `{there}` {place}"),
        None => format!("there's no `{call}` {place}"),
    }
}

fn hash(parts: &[&str]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;

    for part in parts {
        for byte in part.bytes().chain([0xff]) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
    }

    hash
}

#[cfg(any(aktor_remote_server, aktor_worker_server))]
pub fn execute<'a>(
    operation: &Registered,
    state: &'a mut dyn Any,
    input: Payload<'static>,
) -> LocalFuture<'a, ErResult<Encoded, WorkerCause>> {
    (operation.run)(state, input)
}

#[derive(Debug, Clone, PartialEq, Eq, pakke::Pak)]
pub struct Operations(pub Vec<String>);
impl Operations {
    #[cfg(aktor_remote)]
    pub fn for_remote<S: 'static, Role: 'static>() -> Self {
        let mut operations: Vec<_> = registered::<S, Role>()
            .filter(|operation| operation.remote)
            .map(|operation| operation.signature())
            .collect();
        operations.sort_unstable();
        Self(operations)
    }

    pub fn supports(&self, required: &Self) -> bool {
        if self.0.is_sorted() {
            required
                .0
                .iter()
                .all(|operation| self.0.binary_search(operation).is_ok())
        } else {
            required
                .0
                .iter()
                .all(|operation| self.0.contains(operation))
        }
    }

    pub fn for_actor<S: 'static, Role: 'static>() -> Self {
        let mut operations: Vec<_> = registered::<S, Role>()
            .map(|operation| operation.signature())
            .collect();

        operations.sort_unstable();
        Self(operations)
    }
}

#[cfg(aktor_remote_server)]
#[derive(Er)]
pub struct DispatchErr {
    pub cause: WorkerCause,
    pub outcome: AktorDeliveryOutcome,
}
#[cfg(aktor_remote_server)]
fn dispatched(output: ErResult<Encoded, WorkerCause>) -> Result<Encoded, (DispatchErr, String)> {
    let outcome = match &output {
        Err(error) if error.er_find::<super::ReadInputErr>().is_some() => NeverRan,
        Ok(_) | Err(_) => MayHaveRun,
    };

    Ok(output.er_with(|cause| (cause.clone(), outcome))?)
}

#[cfg(any(aktor_remote_server, aktor_browser_workers))]
#[derive(Debug)]
pub struct AktorRegistry(Vec<Registered>);
#[cfg(any(aktor_remote_server, aktor_browser_workers))]
impl AktorRegistry {
    #[cfg(all(feature = "testing", aktor_remote_server))]
    pub async fn dispatch_mock(
        &self,
        handlers: &mut crate::testing::Handlers,
        name: String,
        input: impl Into<Payload<'static>>,
    ) -> Result<Vec<u8>, (DispatchErr, String)> {
        let Some(operation) = self.resolve(&name) else {
            er_bail!((WorkerCause::UnknownOperation(name), NeverRan));
        };

        dispatched((operation.mock)(handlers, input.into()).await)
    }

    #[cfg(aktor_remote)]
    pub fn for_remote<S: 'static, Role: 'static>() -> Result<Self, (WorkerCause, String)> {
        let operations = registered::<S, Role>().filter(|operation| operation.remote);

        Ok(Self::collect(operations).er(WorkerCause::setup)?)
    }

    #[cfg(any(aktor_remote_server, aktor_worker_server))]
    pub fn resolve(&self, name: &str) -> Option<&Registered> {
        if self.0.len() <= 16 {
            return self.0.iter().find(|operation| operation.name == name);
        }

        if let Some(first) = self.0.first()
            && first.name == name
        {
            return Some(first);
        }

        self.0
            .binary_search_by_key(&name, |operation| operation.name)
            .ok()
            .map(|index| &self.0[index])
    }

    #[cfg(any(all(test, aktor_remote_server), aktor_browser_workers))]
    pub(super) fn for_actor<S: 'static, Role: 'static>() -> ErResult<Self, WorkerCause> {
        Self::collect(registered::<S, Role>()).er(WorkerCause::setup)
    }

    #[cfg(any(all(test, aktor_remote_server), aktor_worker_server))]
    pub fn for_worker<S: 'static, Role: 'static>() -> Result<Self, (WorkerCause, String)> {
        Ok(Self::for_actor::<S, Role>()?)
    }
}

#[cfg(any(aktor_remote_server, aktor_browser_workers))]
#[derive(Er)]
pub struct CollectOperationsErr {
    pub operation: &'static str,
    pub msg: &'static str,
}

#[cfg(any(aktor_remote_server, aktor_browser_workers))]
impl AktorRegistry {
    fn collect(
        operations: impl Iterator<Item = Registered>,
    ) -> ErResult<Self, CollectOperationsErr> {
        let mut operations: Vec<_> = operations.collect();

        operations.sort_unstable_by_key(|operation| operation.name);

        for pair in operations.windows(2) {
            if pair[0].name == pair[1].name {
                er_bail!((
                    pair[0].name,
                    "duplicate worker operation, functions declared inside other functions share \
                     their module's name. Give one of them #[aktor(name = \"...\")]",
                ));
            }
        }

        Ok(Self(operations))
    }

    #[cfg(aktor_remote)]
    pub fn signatures(&self) -> impl Iterator<Item = (String, &'static str)> {
        self.0.iter().map(|op| (op.signature(), op.name))
    }

    #[cfg(aktor_remote_server)]
    pub fn difference(&self, signature: &str) -> String {
        let call = signature
            .rsplit_once(": ")
            .map_or(signature, |(call, _)| call);
        let ours = self.0.iter().map(|operation| operation.call().into());
        difference(call, ours, "on the server")
    }

    #[cfg(aktor_remote)]
    pub fn operations(&self) -> Operations {
        let mut operations: Vec<_> = self.signatures().map(|(signature, _)| signature).collect();

        operations.sort_unstable();
        Operations(operations)
    }

    #[cfg(aktor_browser_workers)]
    pub(super) fn worker_build<S: crate::AktorWebWorkerContract>(&self) -> super::WorkerBuild {
        use crate::types::worker_start::Start;

        let contract = hash(&[
            S::Start::KIND,
            &pakke::shape::<S::Config>(),
            &pakke::shape::<<S::Start as Start>::Ready>(),
            &pakke::shape::<<S::Start as Start>::Error>(),
        ]);

        let mut operations: Vec<_> = self
            .0
            .iter()
            .map(|operation| (operation.call(), (operation.hash)()))
            .collect();

        operations.sort_unstable();
        super::WorkerBuild {
            contract,
            operations,
        }
    }

    #[cfg(aktor_remote_server)]
    pub async fn dispatch<S: 'static>(
        &self,
        state: &mut S,
        name: String,
        input: impl Into<Payload<'static>>,
    ) -> Result<Vec<u8>, (DispatchErr, String)> {
        let Some(operation) = self.resolve(&name) else {
            er_bail!((WorkerCause::UnknownOperation(name), NeverRan));
        };

        dispatched(execute(operation, state, input.into()).await)
    }
}

#[derive(Debug)]
pub struct Exporter<D>(pub PhantomData<D>);

/// The macro calls this on `&&&Exporter`, and rustc takes the impl with the most `&` that fits.
#[doc(hidden)]
pub trait Register {
    fn register(self) -> Option<Registered>;
}
impl<D> Register for &Exporter<D> {
    fn register(self) -> Option<Registered> {
        None
    }
}
// Without a contract no page can start it, so in the browser only `aktor-remote`'s side of this is left.
#[cfg(not(aktor_browser_workers))]
impl<D> Register for &&Exporter<D>
where
    D: Described<Export: Exported<Function = D>, Codec: Codec<D::Input> + Codec<D::Output>>
        + 'static,
{
    fn register(self) -> Option<Registered> {
        Some(registered_as::<D>())
    }
}
impl<D> Register for &&&Exporter<D>
where
    D: Described<
            State: crate::AktorWebWorkerContract,
            Export: Exported<Function = D>,
            Codec: Codec<D::Input> + Codec<D::Output>,
        > + 'static,
{
    fn register(self) -> Option<Registered> {
        // This is all that keeps the body in the file, so without it the linker drops everything only that body uses.
        #[cfg(aktor_worker_server)]
        if !<D::State as crate::AktorWebWorkerContract>::SERVED {
            return None;
        }

        Some(registered_as::<D>())
    }
}

fn registered_as<D>() -> Registered
where
    D: Described<Export: Exported<Function = D>, Codec: Codec<D::Input> + Codec<D::Output>>
        + 'static,
{
    Registered {
        name: <D::Export as Exported>::NAME,
        arguments: <D::Export as Exported>::ARGUMENTS,
        state: TypeId::of::<D::State>(),
        role: TypeId::of::<D::Role>(),
        codec: <D::Codec as Codec<D::Input>>::NAME,
        hash: || {
            hash(&[
                <D::Codec as Codec<D::Input>>::NAME,
                &<D::Codec as Codec<D::Input>>::shape(),
                <D::Codec as Codec<D::Output>>::NAME,
                &<D::Codec as Codec<D::Output>>::shape(),
            ])
        },
        #[cfg(aktor_worker_server)]
        state_name: type_name::<D::State>,
        #[cfg(aktor_remote)]
        remote: <D::Export as Exported>::REMOTE,
        #[cfg(any(aktor_remote_server, aktor_worker_server))]
        run: run::<D>,
        #[cfg(all(feature = "testing", aktor_remote_server))]
        mock: run_mock::<D>,
    }
}

#[cfg(all(feature = "testing", aktor_remote_server))]
fn run_mock<'a, D>(
    handlers: &'a mut crate::testing::Handlers,
    bytes: Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerCause>>
where
    D: Described<Export: Exported<Function = D>, Codec: Codec<D::Input> + Codec<D::Output>>
        + 'static,
{
    Box::pin(async move {
        let input = <D::Codec as Codec<D::Input>>::decode(&bytes)
            .er(super::ReadInputErr::new)
            .er(WorkerCause::codec)?;
        drop(bytes);

        let output = handlers
            .run(<D::Export as Exported>::NAME, Box::new(input))
            .await
            .er(|| WorkerCause::unknown_operation(<D::Export as Exported>::NAME))?;
        let output = output.downcast::<D::Output>().ok().er(|| {
            WorkerCause::wrong_type(<D::Export as Exported>::NAME, type_name::<D::Output>())
        })?;

        <D::Codec as Codec<D::Output>>::encode(&output).er(WorkerCause::codec)
    })
}

#[cfg(any(aktor_remote_server, aktor_worker_server))]
fn run<'a, D>(
    state: &'a mut dyn Any,
    input: Payload<'static>,
) -> LocalFuture<'a, ErResult<Encoded, WorkerCause>>
where
    D: Described<Export: Exported<Function = D>, Codec: Codec<D::Input> + Codec<D::Output>>
        + 'static,
{
    Box::pin(async move {
        let state = state.downcast_mut::<D::State>().er(|| {
            WorkerCause::wrong_type(<D::Export as Exported>::NAME, type_name::<D::State>())
        })?;

        run_export::<D>(state, input).await
    })
}

fn all_registered() -> impl Iterator<Item = Registered> {
    #[cfg(not(target_family = "wasm"))]
    let registrations = inventory::iter::<Registration>.into_iter();
    #[cfg(target_family = "wasm")]
    let registrations = super::exports::registrations().into_iter();

    registrations.filter_map(|registration| registration.0())
}

fn registered<S: 'static, Role: 'static>() -> impl Iterator<Item = Registered> {
    all_registered().filter(|operation| {
        operation.state == TypeId::of::<S>() && operation.role == TypeId::of::<Role>()
    })
}

#[cfg(aktor_worker_server)]
pub fn carried_along<S: 'static>() -> BTreeMap<&'static str, usize> {
    let mut states = BTreeMap::new();
    for operation in all_registered().filter(|operation| operation.state != TypeId::of::<S>()) {
        *states.entry((operation.state_name)()).or_default() += 1;
    }

    states
}

#[doc(hidden)]
#[macro_export]
#[cfg(aktor_worker_registration)]
macro_rules! __aktor_register_worker {
    ($function:ident) => {
        $crate::__aktor_register!($function);
    };
}

#[doc(hidden)]
#[macro_export]
#[cfg(not(aktor_worker_registration))]
macro_rules! __aktor_register_worker {
    ($($operation:tt)*) => {};
}

#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_register {
    (require $(#[$attribute:meta])* $($ty:ty),+) => {
        $(#[$attribute])*
        const _: () = {
            const fn require_codec<T: $crate::Pak>() {}

            $(require_codec::<$ty>();)+
        };
    };
    (answer $(#[$attribute:meta])* $ty:ty) => {
        $(#[$attribute])*
        const _: () = {
            const fn require_answer<T: $crate::worker::Answer>() {}

            require_answer::<$ty>();
        };
    };
    ($function:ident, true) => {
        $crate::__aktor_register!($function);
    };
    ($function:ident, false) => {
        $crate::__aktor_register_worker!($function);
    };
    ($function:ident) => {
        #[allow(deprecated)]
        const _: () = {
            fn registration() -> ::core::option::Option<$crate::worker::Registered> {
                use $crate::worker::Register as _;

                (&&&$crate::worker::Exporter::<$function>(::core::marker::PhantomData)).register()
            }

            #[cfg(not(target_family = "wasm"))]
            $crate::worker::inventory::submit! {
                $crate::worker::Registration(registration)
            }

            // inventory registers in constructors. In Wasm the linker reruns those on every call from JS,
            // so there we go through the exports ourselves.
            #[cfg(target_family = "wasm")]
            #[unsafe(export_name = ::core::concat!(
                "__aktor_register_", ::core::module_path!(), "@", ::core::env!("CARGO_PKG_VERSION"),
                ":", ::core::file!(), ":", ::core::line!(), ":", ::core::column!(), ":", ::core::stringify!($function)
            ))]
            pub extern "C" fn exported() {
                $crate::worker::register($crate::worker::Registration(registration));
            }
        };
    };
}

shows! {
    [] Registered (operation => name: operation.name);
}

#[cfg(all(test, aktor_remote_server))]
mod tests {
    use super::*;

    struct State(usize);
    struct Duplicate;
    struct First;
    struct Second;

    fn first<'a>(
        state: &'a mut dyn Any,
        _: Payload<'static>,
    ) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerCause>> {
        Box::pin(async move {
            state.downcast_mut::<State>().unwrap().0 += 1;
            Ok(Vec::new())
        })
    }

    fn second<'a>(
        state: &'a mut dyn Any,
        _: Payload<'static>,
    ) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerCause>> {
        Box::pin(async move {
            state.downcast_mut::<State>().unwrap().0 += 17;
            Ok(Vec::new())
        })
    }

    fn operation<Role: 'static>(run: Run) -> Option<Registered> {
        Some(Registered {
            name: "same operation",
            arguments: &[],
            state: TypeId::of::<State>(),
            role: TypeId::of::<Role>(),
            codec: "",
            hash: || 0,
            #[cfg(aktor_remote)]
            remote: false,
            run,
            #[cfg(all(feature = "testing", aktor_remote_server))]
            mock: |_, _| Box::pin(async { er_bail!(WorkerCause::Closed) }),
        })
    }

    inventory::submit!(Registration(|| operation::<Duplicate>(first)));
    inventory::submit!(Registration(|| operation::<Duplicate>(second)));
    inventory::submit!(Registration(|| operation::<First>(first)));
    inventory::submit!(Registration(|| operation::<Second>(second)));

    #[tokio::test]
    async fn names_are_unambiguous() -> ErTest {
        let mut state = State(0);

        er_assert_err!(
            AktorRegistry::for_actor::<State, Duplicate>(),
            WorkerCause::Setup
        );

        let first = AktorRegistry::for_actor::<State, First>().er_test()?;
        first
            .dispatch(&mut state, "same operation".into(), Vec::new())
            .await
            .er_test()?;
        assert_eq!(state.0, 1);

        AktorRegistry::for_actor::<State, Second>()
            .er_test()?
            .dispatch(&mut state, "same operation".into(), Vec::new())
            .await
            .er_test()?;
        assert_eq!(state.0, 18);

        Ok(())
    }

    #[test]
    fn lookup() -> ErTest {
        for count in [16, 17] {
            let registry = AktorRegistry::collect((0..count).rev().map(|index| {
                let mut operation = operation::<First>(first).unwrap();

                operation.name =
                    Box::leak(format!("catalogue::operation_{index:03}").into_boxed_str());
                operation
            }))?;

            for operation in &registry.0 {
                assert!(core::ptr::eq(
                    registry.resolve(operation.name).unwrap(),
                    operation
                ));
            }

            assert!(registry.resolve("catalogue::operation_missing").is_none());
        }

        Ok(())
    }
}
