use super::*;
use crate::setup::{Member, group::Launch};
use crate::start_context::{AktorStartContext, GroupCreation};
use crate::{
    Aktor, AktorGroup, AktorHooks, AktorKind, AktorNew, AktorStartReason, AktorStuck,
    dispatch::{OwnedState, ReadCall, ReadState, WriteCall, WriteState},
    operation::Operation,
    setup::{AktorThreadFuture, InvalidMember, group::AktorLaunch},
};
use core::{future::Future, ops::AsyncFnOnce};
use er::*;

/// Drive a test's calls until they finish. A crashed actor fails the test with its close report.
pub async fn drive<H, F: core::future::IntoFuture>(
    app: &crate::AktorStarted<H>,
    calls: F,
) -> F::Output {
    tokio::select! {
        biased;
        report = app.wait_until_closed() => panic!("test app closed before its calls finished: {report}"),
        output = calls.into_future() => output,
    }
}

/// A test actor with its own queue and handlers, without constructing the production resource.
pub struct Mock<S, Role = ()> {
    actor: Aktor<Handlers>,
    state: PhantomData<fn() -> (S, Role)>,
}

impl<S: 'static, Role: 'static> Member for Preset<S, Role> {
    type Error = core::convert::Infallible;
    type Inputs = ();

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = AktorGroup;
    type Handles = Mock<S, Role>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S: 'static, Role: 'static> Launch for Preset<S, Role> {
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        Ok(())
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        "test handlers"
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

    fn begin(&self, _: GroupCreation, group: &mut AktorGroup) -> ErResult<(), AktorStartReason> {
        // Without a Tokio runtime around, the standard group is the one that can start.
        #[cfg(all(feature = "tokio", feature = "std_thread"))]
        let started = match tokio::runtime::Handle::try_current() {
            Ok(_) => group.start(),
            Err(_) => group.start_standard(),
        };
        #[cfg(all(feature = "tokio", not(feature = "std_thread")))]
        let started = group.start();
        #[cfg(not(feature = "tokio"))]
        let started = group.start_standard();

        started.er_with(|error| error.start_reason())
    }

    fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> <Self as Member>::Handles {
        Mock {
            actor: Aktor::closed_handle(name, group.killswitch()),
            state: PhantomData,
        }
    }

    fn launch(self, context: AktorStartContext<AktorGroup>, (): ()) -> AktorLaunch<Self> {
        let (actor, ready, owners) = launch_handlers(self.into(), context)?;

        Ok((
            Mock {
                actor,
                state: PhantomData,
            },
            ready,
            owners,
        ))
    }
}

type HandlersLaunch = Result<
    (
        Aktor<Handlers>,
        AktorThreadFuture<Result<(), crate::setup::StartFailure>>,
        Vec<crate::ActorId>,
    ),
    crate::setup::StartFailure,
>;

/// The mock runs on whichever backend its group already uses.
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
                hooks: AktorHooks::NONE,
                capacity: 32,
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
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        context,
        (),
    )
}

impl<S, Role> Mock<S, Role> {
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    /// The remote test server receives its mock operations on this queue.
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
    type Request<Fut> = crate::message::Request<Handlers, O>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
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
    type Request<Fut> = crate::message::Request<Handlers, O>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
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
    type Sender<Fut> = crate::message::LatestSender<I>;
    type Results = crate::message::LatestResults<O>;

    fn session<F, Fut>(
        self,
        operation: Operation,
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

async fn invoke<I: Send + 'static, O: Send + 'static>(
    handlers: &mut Handlers,
    body: TypeId,
    operation: Operation,
    input: I,
) -> O {
    let output = handlers
        .run_local(body, operation.name, Box::new(input))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    *output
        .downcast::<O>()
        .unwrap_or_else(|_| panic!("incorrect test output for {}", operation.name))
}

fn request<I: Send + 'static, O: Send + 'static>(
    handle: &crate::listener::Handle<Handlers>,
    body: TypeId,
    operation: Operation,
    input: I,
) -> crate::message::Request<Handlers, O> {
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
