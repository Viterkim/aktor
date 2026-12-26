#[cfg(any(aktor_task, aktor_browser_local))]
use crate::group::shutdown::bounded_by;
#[cfg(any(aktor_task, aktor_browser_local))]
use crate::group::turns::Asks;
use crate::{AktorFailureInput, AktorOperation};
use alloc::boxed::Box;
use core::{task::Poll, time::Duration};

#[derive(Clone)]
pub(crate) enum StopSignal {
    Local(alloc::rc::Rc<dyn LocalStop>),
    #[cfg(any(aktor_task, aktor_browser_local))]
    Native(crate::AktorKillSwitch),
}
impl StopSignal {
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    pub fn past_grace(&self, grace: Duration) -> Box<dyn Fn() -> bool> {
        let Self::Local(kill) = self;
        kill.past_grace(grace)
    }

    #[cfg(any(aktor_task, aktor_browser_local))]
    pub fn stop_asking(&self) {
        match self {
            Self::Local(_) => {}
            Self::Native(kill) => kill.turns().stop_asking(Asks::PushesPileUp),
        }
    }

    pub fn grace(&self) -> Duration {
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

    #[cfg(feature = "std")]
    pub fn closed_by_quit(&self) -> bool {
        match self {
            Self::Local(kill) => kill.closed_by_quit(),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.closed_by_quit(),
        }
    }

    pub async fn end_within<F: Future>(&self, end: F) -> Option<F::Output> {
        match self {
            Self::Local(kill) => within(end, kill.cleanup_turn().await?).await,
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => {
                let until = kill.local_cleanup_turn().await?;
                bounded_by(until, || kill.ends_by(until), end).await
            }
        }
    }

    pub async fn wait_stopping(&self) {
        match self {
            Self::Local(kill) => kill.stopping().await,
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.wait_stopping().await,
        }
    }

    pub fn tell(&self, told: (crate::AktorFailure, alloc::string::String)) {
        match self {
            Self::Local(kill) => kill.tell(told),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.tell(told),
        }
    }

    pub fn record(&self, failure: AktorFailureInput, startup: bool) -> crate::Delivery {
        match self {
            Self::Local(kill) => kill.record_failure(failure, startup),
            #[cfg(any(aktor_task, aktor_browser_local))]
            Self::Native(kill) => kill.record_failure(failure, startup, |_| {}),
        }
    }
}
pub async fn within<F: Future>(
    end: F,
    mut timer: crate::message::LocalFuture<'static, ()>,
) -> Option<F::Output> {
    let mut end = core::pin::pin!(end);

    core::future::poll_fn(|cx| {
        if let Poll::Ready(output) = end.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }

        timer.as_mut().poll(cx).map(|()| None)
    })
    .await
}

pub(crate) trait LocalStop {
    fn late_call(&self, name: &str, operation: AktorOperation) -> bool;
    fn late_input(&self, name: &str, operation: AktorOperation);
    fn tell(&self, told: (crate::AktorFailure, alloc::string::String));
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    fn past_grace(&self, grace: Duration) -> Box<dyn Fn() -> bool>;
    fn grace(&self) -> Duration;
    fn tick(&self) -> crate::message::LocalFuture<'static, ()>;
    fn driver_failure(&self) -> Option<crate::FailureId>;
    fn init_evidence(&self, init: crate::InitState);
    fn is_stopping(&self) -> bool;
    fn stopping(&self) -> crate::message::LocalFuture<'static, ()>;
    #[cfg(feature = "std")]
    fn closed_by_quit(&self) -> bool;
    fn cleanup_turn(
        &self,
    ) -> crate::message::LocalFuture<'_, Option<crate::message::LocalFuture<'static, ()>>>;
    fn record_failure(&self, failure: AktorFailureInput, startup: bool) -> crate::Delivery;
}
impl<Clock: super::clock::AktorGroupClock> LocalStop for super::group::AktorKillSwitch<Clock> {
    fn late_call(&self, name: &str, operation: AktorOperation) -> bool {
        self.late_call(name, operation)
    }

    fn late_input(&self, name: &str, operation: AktorOperation) {
        self.late_input(name, operation);
    }

    fn tell(&self, told: (crate::AktorFailure, alloc::string::String)) {
        self.tell(told);
    }

    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    fn past_grace(&self, grace: Duration) -> Box<dyn Fn() -> bool> {
        let deadline = Clock::deadline(grace);
        Box::new(move || Clock::deadline(Duration::ZERO) > deadline)
    }

    fn grace(&self) -> Duration {
        self.grace()
    }

    fn tick(&self) -> crate::message::LocalFuture<'static, ()> {
        Clock::wait(Clock::deadline(self.grace() / crate::report::TICKS))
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

    #[cfg(feature = "std")]
    fn closed_by_quit(&self) -> bool {
        self.closed_by_quit()
    }

    fn cleanup_turn(
        &self,
    ) -> crate::message::LocalFuture<'_, Option<crate::message::LocalFuture<'static, ()>>> {
        Box::pin(self.cleanup_turn())
    }

    fn record_failure(&self, failure: AktorFailureInput, startup: bool) -> crate::Delivery {
        self.record_failure(failure, startup)
    }
}

impl<Clock: super::clock::AktorGroupClock> From<super::group::AktorKillSwitch<Clock>>
    for StopSignal
{
    fn from(kill: super::group::AktorKillSwitch<Clock>) -> Self {
        Self::Local(alloc::rc::Rc::new(kill))
    }
}
