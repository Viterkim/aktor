use crate::{AktorFailureInput, AktorOperation};
use alloc::boxed::Box;
use core::time::Duration;

#[derive(Clone)]
pub(crate) enum StopSignal {
    Local(alloc::rc::Rc<dyn LocalStop>),
    #[cfg(any(aktor_task, aktor_browser_local))]
    Native(crate::AktorKillSwitch),
}
impl StopSignal {
    #[cfg(not(aktor_instant))]
    pub fn past_grace(&self, grace: Duration) -> Box<dyn Fn() -> bool> {
        let Self::Local(kill) = self;
        kill.past_grace(grace)
    }

    pub fn grace(&self) -> Option<Duration> {
        match self {
            Self::Local(kill) => kill.grace(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.grace(),
        }
    }

    pub(crate) fn driver_failure(&self) -> Option<crate::FailureId> {
        match self {
            Self::Local(kill) => kill.driver_failure(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(_) => None,
        }
    }

    pub(crate) fn init_evidence(&self, init: crate::InitState) {
        match self {
            Self::Local(kill) => kill.init_evidence(init),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.init_evidence(init),
        }
    }

    pub fn is_stopping(&self) -> bool {
        match self {
            Self::Local(kill) => kill.is_stopping(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.is_stopping(),
        }
    }

    pub fn asked_to_stop(&self) -> bool {
        match self {
            Self::Local(kill) => kill.asked_to_stop(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.asked_to_stop(),
        }
    }

    pub async fn cleanup_turn(&self) -> bool {
        match self {
            Self::Local(kill) => kill.cleanup_turn().await,
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.local_cleanup_turn().await,
        }
    }

    pub async fn wait_stopping(&self) {
        match self {
            Self::Local(kill) => kill.stopping().await,
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.wait_stopping().await,
        }
    }

    pub fn report_failure(&self, failure: (crate::AktorFailure, alloc::string::String)) {
        match self {
            Self::Local(kill) => kill.report_failure(failure),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.report_failure(failure),
        }
    }

    pub fn record(&self, failure: AktorFailureInput, startup: bool) -> crate::Delivery {
        match self {
            Self::Local(kill) => kill.record_failure(failure, startup),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.record_failure(failure, startup, |_| {}),
        }
    }

    pub fn job_failed(&self, failure: AktorFailureInput) -> crate::Delivery {
        match self {
            Self::Local(kill) => kill.job_failed(failure),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.work_failed(failure),
        }
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn retire(&self) {
        match self {
            Self::Local(kill) => kill.retire(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.retire_self(),
        }
    }

    pub fn is_closing(&self) -> bool {
        match self {
            Self::Local(kill) => kill.is_stopping(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.is_closing(),
        }
    }
}

pub(crate) trait LocalStop {
    fn late_call(&self, name: &str, operation: AktorOperation) -> bool;
    fn late_input(&self, name: &str, operation: AktorOperation);
    fn report_failure(&self, failure: (crate::AktorFailure, alloc::string::String));
    #[cfg(not(aktor_instant))]
    fn past_grace(&self, grace: Duration) -> Box<dyn Fn() -> bool>;
    fn grace(&self) -> Option<Duration>;
    fn driver_failure(&self) -> Option<crate::FailureId>;
    fn init_evidence(&self, init: crate::InitState);
    fn is_stopping(&self) -> bool;
    fn stopping(&self) -> crate::message::LocalFuture<'static, ()>;
    fn asked_to_stop(&self) -> bool;
    fn cleanup_turn(&self) -> crate::message::LocalFuture<'_, bool>;
    fn record_failure(&self, failure: AktorFailureInput, startup: bool) -> crate::Delivery;
    fn job_failed(&self, failure: AktorFailureInput) -> crate::Delivery;
    fn wake(&self);
    fn task_ended(&self, name: &str);
    #[cfg(any(aktor_threads, feature = "bevy"))]
    fn retire(&self);
}
impl<Clock: super::clock::AktorGroupClock> LocalStop for super::group::AktorKillSwitch<Clock> {
    fn late_call(&self, name: &str, operation: AktorOperation) -> bool {
        self.late_call(name, operation)
    }

    fn late_input(&self, name: &str, operation: AktorOperation) {
        self.late_input(name, operation);
    }

    fn report_failure(&self, failure: (crate::AktorFailure, alloc::string::String)) {
        self.report_failure(failure);
    }

    #[cfg(not(aktor_instant))]
    fn past_grace(&self, grace: Duration) -> Box<dyn Fn() -> bool> {
        let deadline = Clock::deadline(grace);
        Box::new(move || Clock::deadline(Duration::ZERO) > deadline)
    }

    fn grace(&self) -> Option<Duration> {
        self.grace()
    }

    fn driver_failure(&self) -> Option<crate::FailureId> {
        self.driver_failure()
    }

    fn init_evidence(&self, init: crate::InitState) {
        self.init_evidence(init);
    }

    fn is_stopping(&self) -> bool {
        self.is_stopping()
    }

    fn stopping(&self) -> crate::message::LocalFuture<'static, ()> {
        let kill = self.clone();

        Box::pin(async move { kill.wait_stopping().await })
    }

    fn asked_to_stop(&self) -> bool {
        self.asked_to_stop()
    }

    fn cleanup_turn(&self) -> crate::message::LocalFuture<'_, bool> {
        Box::pin(self.cleanup_turn())
    }

    fn record_failure(&self, failure: AktorFailureInput, startup: bool) -> crate::Delivery {
        self.record_failure(failure, startup)
    }

    fn job_failed(&self, failure: AktorFailureInput) -> crate::Delivery {
        self.job_failed(failure)
    }

    fn wake(&self) {
        self.wake();
    }

    fn task_ended(&self, name: &str) {
        self.task_ended(name);
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    fn retire(&self) {
        self.retire_self();
    }
}

impl<Clock: super::clock::AktorGroupClock> From<super::group::AktorKillSwitch<Clock>>
    for StopSignal
{
    fn from(kill: super::group::AktorKillSwitch<Clock>) -> Self {
        Self::Local(alloc::rc::Rc::new(kill))
    }
}
