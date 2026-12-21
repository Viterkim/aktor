use super::*;
use crate::{
    Aktor, AktorExecution, AktorGroup, AktorKind, AktorNew, AktorSetupError, AktorStuck,
    dispatch::{OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    operation::AktorOperation,
    setup::group::{AktorLaunch, Launch, SharedReady},
    start_context::AktorStartContext,
};
use alloc::string::String;
use core::{future::Future, ops::AsyncFnOnce};
use er::*;

/// Fail the test with the close report if the app closes before your calls finish.
pub async fn drive<H, F: core::future::IntoFuture>(
    app: &crate::AktorMain<H>,
    calls: F,
) -> F::Output {
    tokio::select! {
        biased;
        report = app.wait_until_closed() => panic!("test app closed before its calls finished: {report}"),
        output = calls.into_future() => output,
    }
}

pub struct Mock<S, Role = ()> {
    actor: Aktor<Handlers>,
    state: PhantomData<fn() -> (S, Role)>,
}

impl<S: 'static, Role: 'static> Launch<AktorGroup> for Preset<S, Role> {
    type Inputs = ();
    type Given = Mock<S, Role>;
    type Err = core::convert::Infallible;
    type Shape = crate::setup::CannotFail;
    type Ready = SharedReady<Self::Given, Self::Err>;

    #[cfg(feature = "tokio")]
    const KIND: AktorExecution = AktorExecution::TokioThread;
    #[cfg(not(feature = "tokio"))]
    const KIND: AktorExecution = AktorExecution::StdThread;

    fn actor_name(&self) -> &str {
        "test handlers"
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        Ok(())
    }

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        let ready = launch_handlers(self.into(), context)?;

        Ok(Box::pin(async move {
            Ok(Mock {
                actor: ready.await?,
                state: PhantomData,
            })
        }))
    }
}

type HandlersLaunch =
    Result<SharedReady<Aktor<Handlers>, core::convert::Infallible>, crate::setup::StartFailure>;

fn launch_handlers(handlers: Handlers, context: AktorStartContext<AktorGroup>) -> HandlersLaunch {
    #[cfg(all(feature = "tokio", feature = "std_thread"))]
    if let crate::owner::ThreadBackend::Std =
        crate::owner::ThreadBackend::for_group(&context.group)?
    {
        let start = crate::AktorStart::Ready(async move || handlers);

        return Launch::launch(
            AktorNew {
                name: "test handlers".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start,
                end: (),
            },
            context,
            (),
        );
    }

    #[cfg(feature = "tokio")]
    let kind = AktorKind::TokioThread;
    #[cfg(not(feature = "tokio"))]
    let kind = AktorKind::StdThread;

    Launch::launch(
        AktorNew {
            name: "test handlers".into(),
            kind: kind(AktorStuck::Kill),
            start: crate::AktorStart::Ready(async move || handlers),
            end: (),
        },
        context,
        (),
    )
}

impl<S, Role> Mock<S, Role> {
    pub(crate) fn home(&self) -> (crate::ActorId, Option<String>) {
        self.actor.handle.inner.admission.home()
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub fn handler_queue(&self) -> crate::listener::Handle<Handlers> {
        self.actor.handle.clone()
    }
}
impl<S, Role> Clone for Mock<S, Role> {
    fn clone(&self) -> Self {
        Self {
            actor: self.actor.clone(),
            state: PhantomData,
        }
    }
}
impl<S: 'static, Role> ReadState<S, Role> for &Mock<S, Role> {
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role> WriteState<S, Role> for &Mock<S, Role> {
    type Lease = OwnedState<S>;
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> ReadCall<S, I, O, Role>
    for &Mock<S, Role>
{
    type Request<Fut> = crate::message::AktorRequest<Handlers, O>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        request(&self.actor.handle, TypeId::of::<F>(), operation, input)
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> WriteCall<S, I, O, Role>
    for &Mock<S, Role>
{
    type Request<Fut> = crate::message::AktorRequest<Handlers, O>;

    fn dispatch<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        request(&self.actor.handle, TypeId::of::<F>(), operation, input)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role, C>
    crate::latest::TypedSession<S, I, O, OwnedState<S>, Role, C> for &Mock<S, Role>
{
    type Sender<Fut> = crate::message::AktorLatestSender<I>;
    type Results = crate::message::AktorLatestResults<O>;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        _: fn(OwnedState<S>, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: Future<Output = (OwnedState<S>, O)>,
    {
        crate::latest::Session::session(
            &self.actor.handle,
            operation,
            async move |handlers: &mut Handlers, input: I| {
                invoke(handlers, TypeId::of::<F>(), operation, input).await
            },
        )
    }
}

#[derive(Er)]
struct MissingHandler {
    operation: &'static str,
}

async fn invoke<I: Send + 'static, O: Send + 'static>(
    handlers: &mut Handlers,
    body: TypeId,
    operation: AktorOperation,
    input: I,
) -> O {
    let output = handlers
        .run_local(body, Box::new(input))
        .await
        .unwrap_or_else(|| panic!("{}", MissingHandler::new(operation.name)));

    *output
        .downcast::<O>()
        .unwrap_or_else(|_| panic!("incorrect test output for {}", operation.name))
}

fn request<I: Send + 'static, O: Send + 'static>(
    handle: &crate::listener::Handle<Handlers>,
    body: TypeId,
    operation: AktorOperation,
    input: I,
) -> crate::message::AktorRequest<Handlers, O> {
    crate::message::call_async(
        handle,
        operation,
        async move |handlers: &mut Handlers, input| invoke(handlers, body, operation, input).await,
        input,
    )
}

impl<S, Role> crate::start_context::Application for Mock<S, Role> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.actor.application(crate::start_context::GroupCreation)
    }
}
