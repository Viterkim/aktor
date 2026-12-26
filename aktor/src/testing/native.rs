use super::*;
use crate::{
    Aktor, AktorExecution, AktorGroup, AktorKind, AktorNew, AktorSetupError, AktorStuck,
    dispatch::{OnHandle, OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    message::body::Body,
    operation::AktorOperation,
    setup::group::{AktorLaunch, Launch, SharedReady, Starting},
    start_context::AktorStartContext,
};
use alloc::string::String;
use core::future::Future;

/// Fail the test with the close report if the app closes before your calls finish.
pub async fn drive<H, F: core::future::IntoFuture>(
    app: &crate::AktorMain<H>,
    calls: F,
) -> F::Output {
    tokio::select! {
        biased;
        closed = app.closed() => {
            match closed {
                Ok(()) => panic!("test app closed before its calls finished"),
                Err((_, report)) => panic!("test app closed before its calls finished: {report}"),
            }
        }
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
    type Ready = SharedReady<Self::Given>;

    #[cfg(aktor_tokio)]
    const KIND: AktorExecution = AktorExecution::TokioThread;
    #[cfg(all(aktor_std_thread, not(aktor_tokio)))]
    const KIND: AktorExecution = AktorExecution::StdThread;
    #[cfg(aktor_browser_threads)]
    const KIND: AktorExecution = AktorExecution::BrowserThread;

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

type HandlersLaunch = Result<Starting<Aktor<Handlers>, SharedReady>, crate::setup::StartFailure>;

fn launch_handlers(handlers: Handlers, context: AktorStartContext<AktorGroup>) -> HandlersLaunch {
    #[cfg(all(aktor_tokio, aktor_std_thread))]
    if let crate::owner::ThreadBackend::Std =
        crate::owner::ThreadBackend::for_group(&context.group)?
    {
        let start = crate::AktorStart::Ready(async move || handlers);

        return Launch::launch(
            AktorNew {
                name: "test handlers".into(),
                kind: AktorKind::StdThread {
                    stuck: AktorStuck::Cancel,
                },
                start,
                end: (),
            },
            context,
            (),
        );
    }

    #[cfg(aktor_tokio)]
    let kind = AktorKind::TokioThread {
        stuck: AktorStuck::Cancel,
    };
    #[cfg(all(aktor_std_thread, not(aktor_tokio)))]
    let kind = AktorKind::StdThread {
        stuck: AktorStuck::Cancel,
    };
    #[cfg(aktor_browser_threads)]
    let kind = AktorKind::BrowserThread {
        stuck: AktorStuck::Cancel,
    };

    Launch::launch(
        AktorNew {
            name: "test handlers".into(),
            kind,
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

    #[cfg(aktor_remote)]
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
impl<S: 'static, Role> ReadState<S, Role, OnHandle> for &Mock<S, Role> {
    type Lease = OwnedState<S>;
}
impl<S: 'static, Role> WriteState<S, Role, OnHandle> for &Mock<S, Role> {
    type Lease = OwnedState<S>;
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> ReadCall<S, I, O, Role, OnHandle>
    for &Mock<S, Role>
{
    type Request<F, Fut> = crate::message::AktorRequest<Handlers, O>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        request(&self.actor.handle, F::id(), operation, input)
    }
}
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> WriteCall<S, I, O, Role, OnHandle>
    for &Mock<S, Role>
{
    type Request<F, Fut> = crate::message::AktorRequest<Handlers, O>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        request(&self.actor.handle, F::id(), operation, input)
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role, C>
    crate::latest::TypedSession<S, I, O, OwnedState<S>, Role, C> for &Mock<S, Role>
{
    type Sender<F, Fut> = crate::message::AktorLatestSender<I>;
    type Results = crate::message::AktorLatestResults<O>;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        crate::latest::Session::session(
            &self.actor.handle,
            operation,
            async move |handlers: &mut Handlers, input: I| {
                invoke(handlers, F::id(), operation, input).await
            },
        )
    }
}

async fn invoke<I: Send + 'static, O: Send + 'static>(
    handlers: &mut Handlers,
    body: TypeId,
    operation: AktorOperation,
    input: I,
) -> O {
    let output = handlers
        .run_local(operation.name, body, Box::new(input))
        .await
        .unwrap_or_else(|error| panic!("{}", error.top));

    *output.downcast::<O>().unwrap_or_else(|_| {
        panic!(
            "the test handler for {} didn't return `{}`",
            operation.name,
            core::any::type_name::<O>()
        )
    })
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

shows! {
    [S, Role] Mock<S, Role>;
}
