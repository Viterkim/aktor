use super::*;
use crate::dispatch::Export;
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
use crate::message::LocalFuture;
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
use core::any::Any;
use core::{
    any::{TypeId, type_name},
    marker::PhantomData,
};
#[cfg(test)]
use er::*;

pub struct Registration(pub fn() -> Option<Registered>);
inventory::collect!(Registration);

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
type Run = for<'a> fn(
    &'a mut dyn Any,
    Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>>;
#[cfg(all(
    feature = "testing",
    any(test, all(feature = "remote", unix, not(target_family = "wasm")))
))]
type MockRun = for<'a> fn(
    &'a mut crate::testing::Handlers,
    Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>>;

pub struct Registered {
    name: &'static str,
    state: TypeId,
    role: TypeId,
    input: &'static str,
    output: &'static str,
    codec: &'static str,
    wire_shape: fn(&mut crate::data::WireShape),
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    remote: bool,
    #[cfg(any(
        test,
        all(feature = "remote", unix, not(target_family = "wasm")),
        all(target_family = "wasm", feature = "wasm_browser_worker_server")
    ))]
    run: Result<Run, MissingHandlerErr>,
    #[cfg(all(
        feature = "testing",
        any(test, all(feature = "remote", unix, not(target_family = "wasm")))
    ))]
    mock: MockRun,
}
impl Registered {
    pub fn name(&self) -> &'static str {
        self.name
    }

    fn signature(&self) -> String {
        let mut shape = crate::data::WireShape::default();
        (self.wire_shape)(&mut shape);

        format!(
            "{}: {} -> {} {:016x}{}",
            self.name, self.input, self.output, shape.hash, self.codec,
        )
    }
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
pub fn execute<'a>(
    operation: &Registered,
    state: &'a mut dyn Any,
    input: Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>> {
    match operation.run {
        Ok(run) => run(state, input),
        Err(error) => {
            Box::pin(async move { er_bail!(WorkerError::new(WorkerCause::Setup), error) })
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, aktor_macros::AktorData)]
pub struct Operations(pub Vec<String>);
impl Operations {
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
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

/// Operations offered by an actor during the worker or remote handshake.
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
pub struct Registry(Vec<Registered>);
#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
impl Registry {
    #[cfg(any(test, all(feature = "remote", unix, not(target_family = "wasm"))))]
    fn reported(tree: ErTree<WorkerError>) -> (WorkerError, String) {
        let report = crate::report::user_report(tree.er_snapshot());
        (tree.top, report)
    }

    #[cfg(all(
        feature = "testing",
        any(test, all(feature = "remote", unix, not(target_family = "wasm")))
    ))]
    pub async fn dispatch_mock(
        &self,
        handlers: &mut crate::testing::Handlers,
        name: String,
        input: impl Into<Payload<'static>>,
    ) -> Result<Vec<u8>, (WorkerError, String)> {
        let result = match self.resolve(&name) {
            Some(operation) => (operation.mock)(handlers, input.into()).await,
            None => Err(er_new!(WorkerError::new(WorkerCause::UnknownOperation(
                name
            )))),
        };
        match result {
            Ok(value) => Ok(value),
            Err(error) => Err(Self::reported(error)),
        }
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub fn for_remote<S: 'static, Role: 'static>() -> Result<Self, (WorkerError, String)> {
        match Self::collect(registered::<S, Role>().filter(|operation| operation.remote))
            .er(|| WorkerError::new(WorkerCause::Setup))
        {
            Ok(registry) => Ok(registry),
            Err(error) => Err(Self::reported(error)),
        }
    }

    #[cfg(any(
        test,
        all(feature = "remote", unix, not(target_family = "wasm")),
        all(target_family = "wasm", feature = "wasm_browser_worker_server")
    ))]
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

    #[cfg(any(test, all(target_family = "wasm", feature = "wasm_browser_workers")))]
    pub fn for_actor<S: 'static, Role: 'static>() -> ErResult<Self, WorkerError> {
        Self::collect(registered::<S, Role>()).er(|| WorkerError::new(WorkerCause::Setup))
    }
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
#[derive(Er)]
pub struct CollectOperationsErr {
    pub operation: &'static str,
    pub msg: &'static str,
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
impl Registry {
    fn collect(
        operations: impl Iterator<Item = Registered>,
    ) -> ErResult<Self, CollectOperationsErr> {
        let mut operations: Vec<_> = operations.collect();

        operations.sort_unstable_by_key(|operation| operation.name);

        for pair in operations.windows(2) {
            if pair[0].name == pair[1].name {
                er_bail!(CollectOperationsErr::new(
                    pair[0].name,
                    "duplicate worker operation, functions declared inside other functions share \
                     their module's name. Give one of them #[aktor(name = \"...\")]",
                ));
            }
        }

        Ok(Self(operations))
    }
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(feature = "wasm_browser_worker_server", target_family = "wasm")
))]
#[derive(Clone, Copy, Er)]
pub struct MissingHandlerErr {
    pub operation: &'static str,
    pub selector: &'static str,
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_workers")
))]
impl Registry {
    /// Collect the contract's operations and check that this worker build serves all of them.
    #[cfg(any(
        test,
        all(feature = "wasm_browser_worker_server", target_family = "wasm")
    ))]
    pub fn for_worker<C: crate::AktorWorkerContract>() -> ErResult<Self, WorkerError> {
        let registry = Self::for_actor::<C::State, C::Role>()?;

        for operation in &registry.0 {
            operation.run.er(|| WorkerError::new(WorkerCause::Setup))?;
        }

        Ok(registry)
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub fn operations(&self) -> Operations {
        let mut operations: Vec<_> = self.0.iter().map(Registered::signature).collect();

        operations.sort_unstable();
        Operations(operations)
    }

    #[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
    pub fn worker_build<C: crate::AktorWorkerContract>(&self) -> String {
        let mut shape = crate::data::WireShape::default();
        shape.ty::<C::Config>();
        shape.ty::<C::Ready>();
        shape.ty::<C::StartError>();
        shape.ty::<C::EndError>();

        for operation in &self.0 {
            shape.name(operation.name);
            shape.name(operation.codec);
            (operation.wire_shape)(&mut shape);
        }

        format!("{:016x}", shape.hash)
    }

    #[cfg(any(test, all(feature = "remote", unix, not(target_family = "wasm"))))]
    pub async fn dispatch<S: 'static>(
        &self,
        state: &mut S,
        name: String,
        input: impl Into<Payload<'static>>,
    ) -> Result<Vec<u8>, (WorkerError, String)> {
        let result = match self.resolve(&name) {
            Some(operation) => execute(operation, state, input.into()).await,
            None => Err(er_new!(WorkerError::new(WorkerCause::UnknownOperation(
                name
            )))),
        };
        match result {
            Ok(value) => Ok(value),
            Err(error) => Err(Self::reported(error)),
        }
    }
}

pub struct Exporter<E, C = crate::dispatch::DataCodec> {
    pub name: &'static str,
    pub selector: &'static str,
    pub export: PhantomData<(E, C)>,
}

#[doc(hidden)]
pub trait Register {
    fn register<const SERVE: bool>(self) -> Option<Registered>;
}
impl<E, C> Register for &Exporter<E, C> {
    fn register<const SERVE: bool>(self) -> Option<Registered> {
        None
    }
}
impl<E, C> Register for &&Exporter<E, C>
where
    E: Export<C> + Default,
    C: Codec<E::Input> + Codec<E::Output>,
    E::Role: 'static,
    E::Input: 'static,
{
    fn register<const SERVE: bool>(self) -> Option<Registered> {
        Some(Registered {
            name: self.name,
            state: TypeId::of::<E::State>(),
            role: TypeId::of::<E::Role>(),
            input: type_name::<E::Input>(),
            output: type_name::<E::Output>(),
            codec: <C as Codec<E::Input>>::NAME,
            wire_shape: |shape| {
                <C as Codec<E::Input>>::wire_shape(shape);
                <C as Codec<E::Output>>::wire_shape(shape);
            },
            #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
            remote: E::REMOTE,
            #[cfg(any(
                test,
                all(feature = "remote", unix, not(target_family = "wasm")),
                all(target_family = "wasm", feature = "wasm_browser_worker_server")
            ))]
            run: if SERVE {
                Ok(run::<E, C>)
            } else {
                Err(MissingHandlerErr {
                    operation: self.name,
                    selector: self.selector,
                })
            },
            #[cfg(all(
                feature = "testing",
                any(test, all(feature = "remote", unix, not(target_family = "wasm")))
            ))]
            mock: run_mock::<E, C>,
        })
    }
}

#[cfg(all(
    feature = "testing",
    any(test, all(feature = "remote", unix, not(target_family = "wasm")))
))]
fn run_mock<'a, E, C>(
    handlers: &'a mut crate::testing::Handlers,
    bytes: Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>>
where
    E: Export<C>,
    E::Input: 'static,
    C: Codec<E::Input> + Codec<E::Output>,
{
    Box::pin(async move {
        let input = crate::worker::wire::codec(<C as Codec<E::Input>>::decode(&bytes), || {
            WorkerError::new(WorkerCause::Codec)
        })?;
        drop(bytes);

        let output = handlers
            .run(E::NAME, Box::new(input))
            .await
            .er_with(|error| {
                WorkerError::new(WorkerCause::UnknownOperation(error.operation.clone()))
            })?;
        let output = output
            .downcast::<E::Output>()
            .ok()
            .er(|| WorkerError::new(WorkerCause::Protocol))?;

        crate::worker::wire::codec(<C as Codec<E::Output>>::encode(&output), || {
            WorkerError::new(WorkerCause::Codec)
        })
    })
}

#[cfg(any(
    test,
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(target_family = "wasm", feature = "wasm_browser_worker_server")
))]
fn run<'a, E, C>(
    state: &'a mut dyn Any,
    input: Payload<'static>,
) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>>
where
    E: Export<C> + Default,
    C: Codec<E::Input> + Codec<E::Output>,
{
    Box::pin(async move {
        let state = state
            .downcast_mut::<E::State>()
            .er(|| WorkerError::new(WorkerCause::Protocol))?;

        run_export::<E, C>(E::default(), state, input).await
    })
}

fn registered<S: 'static, Role: 'static>() -> impl Iterator<Item = Registered> {
    inventory::iter::<Registration>
        .into_iter()
        .filter_map(|registration| registration.0())
        .filter(|operation| {
            operation.state == TypeId::of::<S>() && operation.role == TypeId::of::<Role>()
        })
}

// Worker builds register ordinary calls too. Native transport only needs explicit remote exports.
#[doc(hidden)]
#[macro_export]
#[cfg(feature = "wasm_browser_workers")]
macro_rules! __aktor_register_worker {
    ($export:ty, $function:ident, $name:expr, $codec:ty, $serve:meta) => {
        $crate::__aktor_register!($export, $function, $name, $codec, $serve);
    };
}

#[doc(hidden)]
#[macro_export]
#[cfg(not(feature = "wasm_browser_workers"))]
macro_rules! __aktor_register_worker {
    ($($operation:tt)*) => {};
}

#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_require_codec {
    ($export:ty, $codec:ty) => {
        const _: () = {
            const fn require_codec<E, C>()
            where
                E: $crate::dispatch::Export<C>,
                C: $crate::worker::Codec<E::Input> + $crate::worker::Codec<E::Output>,
            {
            }

            require_codec::<$export, $codec>();
        };
    };
}

#[doc(hidden)]
#[macro_export]
#[cfg(all(aktor_serve_selected, target_family = "wasm"))]
macro_rules! __aktor_serve {
    ($serve:meta) => {{
        #[allow(unexpected_cfgs)]
        let selected = ::core::cfg!($serve);
        selected
    }};
}

#[doc(hidden)]
#[macro_export]
#[cfg(not(all(aktor_serve_selected, target_family = "wasm")))]
macro_rules! __aktor_serve {
    ($serve:meta) => {
        true
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_register {
    ($export:ty, $function:ident, $name:expr, $codec:ty, true, $serve:meta) => {
        $crate::__aktor_require_codec!($export, $codec);
        $crate::__aktor_register!($export, $function, $name, $codec, $serve);
    };
    ($export:ty, $function:ident, $name:expr, $codec:ty, false, $serve:meta) => {
        $crate::__aktor_register_worker!($export, $function, $name, $codec, $serve);
    };
    ($export:ty, $function:ident, $name:expr, $codec:ty, $serve:meta) => {
        const _: () = {
            fn registration() -> ::core::option::Option<$crate::worker::Registered> {
                use $crate::worker::Register as _;

                // Local calls don't need a transport codec.
                (&&$crate::worker::Exporter::<$export, $codec> {
                    name: $name,
                    selector: ::core::stringify!($serve),
                    export: ::core::marker::PhantomData,
                }).register::<{ $crate::__aktor_serve!($serve) }>()
            }

            $crate::worker::inventory::submit! {
                $crate::worker::Registration(registration)
            }

            #[cfg(target_family = "wasm")]
            #[allow(unsafe_code)]
            // Pull registrations from dependency archives into the Wasm module.
            #[unsafe(export_name = ::core::concat!(
                "__aktor_register_", ::core::module_path!(), "@", ::core::env!("CARGO_PKG_VERSION"),
                ":", ::core::file!(), ":", ::core::line!(), ":", ::core::column!(), ":", ::core::stringify!($function)
            ))]
            pub extern "C" fn anchor() {
                ::core::hint::black_box(registration as fn() -> _);
            }
        };
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    struct State(usize);
    struct Duplicate;
    struct First;
    struct Second;

    fn first<'a>(
        state: &'a mut dyn Any,
        _: Payload<'static>,
    ) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>> {
        Box::pin(async move {
            state.downcast_mut::<State>().unwrap().0 += 1;
            Ok(Vec::new())
        })
    }

    fn second<'a>(
        state: &'a mut dyn Any,
        _: Payload<'static>,
    ) -> LocalFuture<'a, ErResult<Vec<u8>, WorkerError>> {
        Box::pin(async move {
            state.downcast_mut::<State>().unwrap().0 += 17;
            Ok(Vec::new())
        })
    }

    fn operation<Role: 'static>(run: Run) -> Option<Registered> {
        Some(Registered {
            name: "same operation",
            state: TypeId::of::<State>(),
            role: TypeId::of::<Role>(),
            input: "()",
            output: "()",
            codec: "",
            wire_shape: |shape| shape.ty::<()>(),
            #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
            remote: false,
            run: Ok(run),
            #[cfg(all(
                feature = "testing",
                any(test, all(feature = "remote", unix, not(target_family = "wasm")))
            ))]
            mock: |_, _| Box::pin(async { er_bail!(WorkerError::new(WorkerCause::Protocol)) }),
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
            Registry::for_actor::<State, Duplicate>(),
            WorkerError {
                cause: WorkerCause::Setup,
                ..
            }
        );

        let first = Registry::for_actor::<State, First>().er_test()?;
        first
            .dispatch(&mut state, "same operation".into(), Vec::new())
            .await
            .er_test()?;
        Registry::for_actor::<State, Second>()
            .er_test()?
            .dispatch(&mut state, "same operation".into(), Vec::new())
            .await
            .er_test()?;
        assert_eq!(state.0, 18);

        let unknown = er_assert_err!(
            first
                .dispatch(&mut state, "unknown".into(), Vec::new())
                .await
        );

        assert!(
            matches!(unknown.0.cause, WorkerCause::UnknownOperation(name) if name == "unknown")
        );
        assert_eq!(state.0, 18);

        Ok(())
    }

    #[test]
    fn lookup() -> ErTest {
        for count in [0, 1, 16, 17, 85, 256] {
            let registry = Registry(
                (0..count)
                    .map(|index| {
                        let mut operation = operation::<First>(first).unwrap();

                        operation.name =
                            Box::leak(format!("catalogue::operation_{index:03}").into_boxed_str());
                        operation
                    })
                    .collect(),
            );

            for operation in &registry.0 {
                assert!(core::ptr::eq(
                    registry.resolve(operation.name).unwrap(),
                    operation
                ));
            }

            for unknown in [
                "",
                "catalogue::operation_000_extra",
                "catalogue::operation_missing",
            ] {
                assert!(registry.resolve(unknown).is_none());
            }
        }

        assert!(Operations(vec!["z".into(), "a".into()]).supports(&Operations(vec!["z".into()])));
        Ok(())
    }
}
