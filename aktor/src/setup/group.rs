use super::*;
use crate::AktorFailureInput;
use crate::AktorShutdownReport;

pub type AktorLaunch<G, A> = Result<<A as Launch<G>>::Ready, StartFailure<<A as Launch<G>>::Err>>;

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't start here",
    label = "expected an `AktorNew` whose kind runs in this app",
    note = "in `AktorNew`, use `start: AktorStart::Ready(init)` or `start: AktorStart::Try(init)`"
)]
pub trait Launch<G: AktorSetupGroup>: Sized {
    type Inputs;
    type Given: 'static;
    type Err: 'static;
    type Shape: AktorStartShape<Self::Err>;
    type Ready: Future<Output = Result<Self::Given, StartFailure<Self::Err>>> + Unpin;

    const KIND: AktorExecution;

    fn actor_name(&self) -> &str;
    fn validate(&self) -> Result<(), AktorSetupError>;
    fn launch(self, context: AktorStartContext<G>, inputs: Self::Inputs) -> AktorLaunch<G, Self>;
}

pub trait AktorSetupGroup: Sized + Unpin + StartScope + 'static {
    type AktorKillSwitch: Clone + Unpin;
    type Completion: Future<Output = AktorShutdownReport> + Unpin + 'static;
    type Ready<T: 'static>: Future<Output = T> + Unpin;

    fn start_driver(&mut self) -> ErResult<(), AktorStartReason>;
    fn registration(&self) -> Self;
    fn clone_app(&self) -> Self {
        self.registration()
    }

    #[track_caller]
    fn track_member(&mut self);
    fn validate_attempt(&self, name: &str, kind: AktorExecution);
    fn begin_work(&self) {}

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch;
    fn wait_until_closed(&self) -> Self::Completion;
    fn wait_rollback(&self) -> Self::Completion;
    fn fail(&self, failure: AktorFailureInput) -> Self::Completion;

    fn stop(kill: &Self::AktorKillSwitch);
    fn is_stopping(kill: &Self::AktorKillSwitch) -> bool;
    fn wait_stopping(kill: &Self::AktorKillSwitch) -> Self::Ready<()>;
    fn has_actor(kill: &Self::AktorKillSwitch, id: crate::ActorId) -> bool;

    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId>;
    fn start_failed_it(kill: &Self::AktorKillSwitch) -> bool;
    fn failure_text(kill: &Self::AktorKillSwitch, id: crate::FailureId) -> Option<String>;
    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId;
}

#[cfg(aktor_shared_group)]
pub type SharedReady<T, E> =
    <crate::AktorGroup as AktorSetupGroup>::Ready<Result<T, StartFailure<E>>>;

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
    type Completion = AktorThreadFuture<AktorShutdownReport>;

    #[cfg(not(target_family = "wasm"))]
    type Ready<T: 'static> = AktorThreadFuture<T>;
    #[cfg(target_family = "wasm")]
    type Ready<T: 'static> = crate::message::LocalFuture<'static, T>;

    fn start_driver(&mut self) -> ErResult<(), AktorStartReason> {
        #[cfg(all(aktor_dedicated, feature = "std_thread", feature = "tokio"))]
        let started = match tokio::runtime::Handle::try_current() {
            Ok(_) => self.start(),
            Err(_) => self.start_standard(),
        };
        #[cfg(all(aktor_dedicated, feature = "std_thread", not(feature = "tokio")))]
        let started = self.start_standard();
        #[cfg(any(aktor_browser, not(feature = "std_thread")))]
        let started = self.start();

        started.er_with(|error| error.start_reason())
    }

    fn registration(&self) -> Self {
        self.new_registration()
    }

    fn track_member(&mut self) {
        self.track_member();
    }

    fn validate_attempt(&self, name: &str, kind: AktorExecution) {
        self.killswitch().validate_attempt(name, kind);
    }

    fn begin_work(&self) {
        self.killswitch().begin_work();
    }

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch {
        self.killswitch()
    }

    fn wait_until_closed(&self) -> Self::Completion {
        Box::pin(self.killswitch().wait_until_closed())
    }

    fn wait_rollback(&self) -> Self::Completion {
        Box::pin(crate::group::shutdown::wait_rollback(&self.killswitch()))
    }

    fn fail(&self, failure: AktorFailureInput) -> Self::Completion {
        self.killswitch().fail(failure);
        self.wait_until_closed()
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

    fn start_failed_it(kill: &Self::AktorKillSwitch) -> bool {
        kill.start_failed_it()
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
}
