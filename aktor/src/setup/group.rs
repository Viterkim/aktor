use super::*;
use crate::AktorFailureInput;
use crate::CloseRecord;
use crate::message::consumed;
use crate::start_context::StartPoll;
use crate::{
    AktorFailureSource,
    setup::starting::{
        StartupGuard,
        failed::{Rollback, StartExit},
        needs::ForeignHandle,
    },
};
use core::any::Any;
use core::task::{Context, Poll, ready};

pub type AktorLaunch<G, A> = Result<<A as Launch<G>>::Ready, StartFailure>;

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start here",
    label = "expected an `AktorNew` whose kind runs in this app",
    note = "in `AktorNew`, use `start: AktorStart::Ready(init)` or `start: AktorStart::Try(init)`",
    note = "use `AktorStart::Opened(init)` or `TryOpened(init)` to return a value alongside the handle"
)]
pub trait Launch<G: AktorSetupGroup>: Sized {
    type Inputs;
    type Given: 'static;
    type Err: 'static;
    type Shape: AktorStartShape<Self::Err>;
    type Ready: Future<Output = StartAnswer<Self::Given>> + Unpin;

    const KIND: AktorExecution;

    fn actor_name(&self) -> &str;
    fn validate(&self) -> Result<(), AktorSetupError>;
    fn launch(self, context: AktorStartContext<G>, inputs: Self::Inputs) -> AktorLaunch<G, Self>;

    fn launch_role<R: 'static>(
        self,
        context: AktorStartContext<G>,
        inputs: Self::Inputs,
    ) -> AktorLaunch<G, Self> {
        self.launch(context, inputs)
    }

    #[track_caller]
    fn refuse(self, _: &G, _: Self::Inputs) {}
}

#[derive(Debug)]
pub struct Starting<T, Wait> {
    // Drop the waiter first. Dropping the last handle closes the actor.
    wait: Wait,
    handle: Option<T>,
}
impl<T, Wait> Starting<T, Wait> {
    pub fn new(handle: T, wait: Wait) -> Self {
        Self {
            wait,
            handle: Some(handle),
        }
    }
}
impl<T, Wait: Unpin> Unpin for Starting<T, Wait> {}
impl<T, Wait: Future<Output = StartAnswer> + Unpin> Future for Starting<T, Wait> {
    type Output = StartAnswer<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        ready!(Pin::new(&mut self.wait).poll(cx))?;

        Poll::Ready(Ok(self.handle.take().unwrap_or_else(|| consumed())))
    }
}

#[cfg(any(aktor_shared_group, aktor_task))]
pub async fn awaited<T>(kill: crate::AktorKillSwitch, start: impl Future<Output = T>) -> T {
    let mut start = core::pin::pin!(start);

    core::future::poll_fn(|cx| {
        let group = kill.clone();
        let waker = crate::waker::guarded_waker(cx, move |payload| group.driver_panicked(payload));
        start.as_mut().poll(&mut Context::from_waker(&waker))
    })
    .await
}

pub trait AktorSetupGroup: Sized + Unpin + StartScope + 'static {
    type AktorKillSwitch: Clone + Unpin;
    type App: Unpin;
    type Completion: Future<Output = CloseRecord> + Unpin + 'static;
    type Ready<T: 'static>: Future<Output = T> + Unpin;

    fn start_driver(&mut self) -> ErResult<(), AktorStartReason>;
    fn registration(&self) -> Self;
    fn into_app(self) -> Self::App;
    fn clone_app(app: &Self::App) -> Self::App;
    fn close_app(app: &Self::App) -> Self::Completion;
    fn wait_until_closed(app: &Self::App) -> Self::Completion;
    fn is_closed(app: &Self::App) -> bool;
    fn running(app: &Self::App) -> alloc::vec::Vec<crate::AktorRunning>;
    fn asked_to_stop(app: &Self::App) -> bool;
    fn fail_app(app: &Self::App, failure: AktorFailureInput) -> Self::Completion;

    #[track_caller]
    fn track_member(&mut self);
    fn record_unstarted(&self, name: &str, kind: AktorExecution);
    fn refuses(&self, _: AktorExecution) -> Option<&'static str> {
        None
    }

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch;
    fn wait_rollback(&self) -> Self::Completion;

    fn set_start_poll(kill: &Self::AktorKillSwitch, now: StartPoll);
    fn stop(kill: &Self::AktorKillSwitch);
    fn is_stopping(kill: &Self::AktorKillSwitch) -> bool;
    fn wait_stopping(kill: &Self::AktorKillSwitch) -> Self::Ready<()>;
    fn has_actor(kill: &Self::AktorKillSwitch, id: crate::ActorId) -> bool;

    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId>;
    fn failed_start(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId>;
    fn was_stopped(kill: &Self::AktorKillSwitch) -> bool;
    fn failure_text(kill: &Self::AktorKillSwitch, id: crate::FailureId) -> Option<String>;
    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId;
    fn fail(kill: &Self::AktorKillSwitch, failure: AktorFailureInput) -> crate::FailureId;

    // Default methods would recompile this code in every app.
    fn rollback(
        self,
        guard: StartupGuard<Self>,
        exit: StartExit,
        caller: Option<&'static core::panic::Location<'static>>,
    ) -> Self::Ready<Rollback>;
    fn record_start_failure(
        kill: &Self::AktorKillSwitch,
        source: AktorFailureSource<()>,
        snapshot: ErSnapshot,
    ) -> crate::FailureId;
    fn take_start_error(
        kill: &Self::AktorKillSwitch,
        failure: &mut StartFailure<Box<dyn Any>>,
    ) -> Option<(Box<dyn Any>, String)>;
    fn start_dropped(kill: &Self::AktorKillSwitch, source: AktorFailureSource<()>);
    #[track_caller]
    fn foreign_needs(
        &self,
        name: &str,
        kind: AktorExecution,
        foreign: ForeignHandle,
    ) -> StartFailure;
    #[track_caller]
    fn invalid_setup(
        &self,
        name: &str,
        kind: AktorExecution,
        cause: ErTree<AktorStartReason>,
    ) -> StartFailure;
}

macro_rules! startup_failures {
    () => {
        fn rollback(
            self,
            guard: crate::setup::starting::StartupGuard<Self>,
            exit: crate::setup::starting::failed::StartExit,
            caller: Option<&'static core::panic::Location<'static>>,
        ) -> Self::Ready<crate::setup::starting::failed::Rollback> {
            alloc::boxed::Box::pin(crate::setup::starting::failed::rollback(
                self, guard, exit, caller,
            ))
        }

        fn record_start_failure(
            kill: &Self::AktorKillSwitch,
            source: crate::AktorFailureSource<()>,
            snapshot: er::ErSnapshot,
        ) -> crate::FailureId {
            crate::setup::starting::failed::record_start_failure::<Self>(kill, source, snapshot)
        }

        fn take_start_error(
            kill: &Self::AktorKillSwitch,
            failure: &mut crate::setup::StartFailure<alloc::boxed::Box<dyn core::any::Any>>,
        ) -> Option<(alloc::boxed::Box<dyn core::any::Any>, alloc::string::String)> {
            crate::setup::starting::failed::take_start_error::<Self>(kill, failure)
        }

        fn start_dropped(kill: &Self::AktorKillSwitch, source: crate::AktorFailureSource<()>) {
            crate::setup::starting::failed::dropped::<Self>(kill, source);
        }

        fn foreign_needs(
            &self,
            name: &str,
            kind: crate::AktorExecution,
            foreign: crate::setup::starting::needs::ForeignHandle,
        ) -> crate::setup::StartFailure {
            crate::setup::starting::failed::foreign(self, name, kind, foreign)
        }

        fn invalid_setup(
            &self,
            name: &str,
            kind: crate::AktorExecution,
            cause: er::ErTree<crate::AktorStartReason>,
        ) -> crate::setup::StartFailure {
            crate::setup::starting::failed::invalid(self, name, kind, cause)
        }
    };
}
#[cfg(feature = "local")]
pub(crate) use startup_failures;

#[cfg(any(aktor_threads, aktor_task, aktor_browser_workers))]
pub type SharedReady<T = ()> = <crate::AktorGroup as AktorSetupGroup>::Ready<StartAnswer<T>>;

#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
pub trait SharedSend: Send {}
#[cfg(all(aktor_shared_group, not(target_family = "wasm")))]
impl<T: Send> SharedSend for T {}

#[cfg(all(aktor_shared_group, target_family = "wasm"))]
pub trait SharedSend {}
#[cfg(all(aktor_shared_group, target_family = "wasm"))]
impl<T> SharedSend for T {}

#[cfg(aktor_shared_group)]
impl AktorSetupGroup for crate::AktorGroup {
    type AktorKillSwitch = crate::AktorKillSwitch;
    type App = crate::AktorKillSwitch;
    type Completion = AktorThreadFuture<CloseRecord>;

    #[cfg(not(target_family = "wasm"))]
    type Ready<T: 'static> = AktorThreadFuture<T>;
    #[cfg(target_family = "wasm")]
    type Ready<T: 'static> = crate::message::LocalFuture<'static, T>;

    fn start_driver(&mut self) -> ErResult<(), AktorStartReason> {
        #[cfg(all(aktor_std_thread, aktor_tokio))]
        let started = self.start(match tokio::runtime::Handle::try_current() {
            Ok(_) => crate::owner::ThreadBackend::Tokio,
            Err(_) => crate::owner::ThreadBackend::Std,
        });
        #[cfg(all(aktor_std_thread, not(aktor_tokio)))]
        let started = self.start(crate::owner::ThreadBackend::Std);
        #[cfg(all(aktor_tokio, not(aktor_std_thread)))]
        let started = self.start(crate::owner::ThreadBackend::Tokio);
        #[cfg(not(aktor_dedicated))]
        let started = self.start();

        started.er_with(|error| error.start_reason())
    }

    fn registration(&self) -> Self {
        self.new_registration()
    }

    fn into_app(self) -> Self::App {
        self.killswitch()
    }

    fn clone_app(app: &Self::App) -> Self::App {
        app.clone()
    }

    fn close_app(app: &Self::App) -> Self::Completion {
        Self::stop(app);

        #[cfg(not(target_family = "wasm"))]
        return Box::pin(app.closed_by_main());
        #[cfg(target_family = "wasm")]
        Box::pin(app.wait_until_closed())
    }

    fn wait_until_closed(app: &Self::App) -> Self::Completion {
        #[cfg(not(target_family = "wasm"))]
        return Box::pin(app.closed_for_main());
        #[cfg(target_family = "wasm")]
        Box::pin(app.wait_until_closed())
    }

    fn is_closed(app: &Self::App) -> bool {
        app.is_closed()
    }

    fn running(app: &Self::App) -> alloc::vec::Vec<crate::AktorRunning> {
        app.running_now()
    }

    fn asked_to_stop(app: &Self::App) -> bool {
        app.asked_to_stop()
    }

    fn fail_app(app: &Self::App, failure: AktorFailureInput) -> Self::Completion {
        app.fail(failure);
        Self::close_app(app)
    }

    fn track_member(&mut self) {
        self.track_member();
    }

    fn record_unstarted(&self, name: &str, kind: AktorExecution) {
        self.killswitch().record_unstarted(name, kind);
    }

    #[cfg(aktor_browser_threads)]
    fn refuses(&self, kind: AktorExecution) -> Option<&'static str> {
        self.is_out_of_reach(kind).then_some(
            "this kind has to start on the thread that created the app or runner. Use `BrowserThread` or create the runner here",
        )
    }

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch {
        self.killswitch()
    }

    fn wait_rollback(&self) -> Self::Completion {
        Box::pin(crate::group::shutdown::wait_rollback(&self.killswitch()))
    }

    fn set_start_poll(kill: &Self::AktorKillSwitch, now: StartPoll) {
        kill.set_start_poll(now);
    }

    fn stop(kill: &Self::AktorKillSwitch) {
        kill.stop_with(crate::StopCause::Requested);
    }

    fn is_stopping(kill: &Self::AktorKillSwitch) -> bool {
        kill.is_stopping()
    }

    fn wait_stopping(kill: &Self::AktorKillSwitch) -> Self::Ready<()> {
        Box::pin(kill.wait_stopping())
    }

    fn has_actor(kill: &Self::AktorKillSwitch, id: crate::ActorId) -> bool {
        kill.has_actor(id)
    }

    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId> {
        kill.startup_id()
    }

    fn failed_start(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId> {
        kill.failed_start()
    }

    fn was_stopped(kill: &Self::AktorKillSwitch) -> bool {
        kill.was_stopped()
    }

    fn failure_text(kill: &Self::AktorKillSwitch, id: crate::FailureId) -> Option<String> {
        kill.failure_text(id)
    }

    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId {
        kill.fail_startup(failure)
    }

    fn fail(kill: &Self::AktorKillSwitch, failure: AktorFailureInput) -> crate::FailureId {
        kill.fail(failure)
    }

    startup_failures!();
}
