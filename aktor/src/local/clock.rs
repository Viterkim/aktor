use alloc::boxed::Box;
use core::time::Duration;

#[cfg(aktor_tokio)]
#[derive(Debug)]
pub struct Tokio;

#[cfg(feature = "embassy")]
#[derive(Debug)]
pub struct Embassy;

#[cfg(aktor_browser_local)]
#[derive(Debug)]
pub struct Browser;

pub trait AktorGroupClock: 'static {
    type Deadline: Copy + PartialOrd;
    const EXECUTION: crate::AktorExecution = crate::AktorExecution::Local;

    fn deadline(duration: Duration) -> Self::Deadline;
    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()>;

    /// In steps, because each step also waits for our thread. When the thread is busy that gives the time back, up to
    /// one more grace.
    fn wait_turns(grace: Duration) -> crate::message::LocalFuture<'static, ()> {
        const STEPS: u32 = 16;

        Box::pin(async move {
            let last = Self::deadline(grace.saturating_mul(2));
            for _ in 0..STEPS {
                Self::wait(Self::deadline(grace / STEPS)).await;

                if Self::deadline(Duration::ZERO) > last {
                    return;
                }
            }
        })
    }

    /// For `AktorNext::At`. Write your own when your clock isn't the one behind `AktorInstant`.
    #[cfg(aktor_instant)]
    fn wait_until(at: crate::AktorInstant) -> crate::message::LocalFuture<'static, ()> {
        let left = at.saturating_duration_since(crate::AktorInstant::now());
        #[cfg(not(any(aktor_browser, aktor_native_slots)))]
        let left = left.into();

        Self::wait(Self::deadline(left))
    }
}

#[cfg(feature = "embassy")]
impl AktorGroupClock for Embassy {
    type Deadline = embassy_time::Instant;
    const EXECUTION: crate::AktorExecution = crate::AktorExecution::EmbassyLocal;

    fn deadline(duration: Duration) -> Self::Deadline {
        crate::timeout::embassy_deadline(embassy_time::Instant::now(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        Box::pin(embassy_time::Timer::at(deadline))
    }

    #[cfg(not(any(aktor_browser, aktor_native_slots)))]
    fn wait_until(at: crate::AktorInstant) -> crate::message::LocalFuture<'static, ()> {
        Self::wait(at)
    }
}

#[cfg(aktor_tokio)]
impl AktorGroupClock for Tokio {
    type Deadline = std::time::Instant;

    fn deadline(duration: Duration) -> Self::Deadline {
        crate::group::shutdown_deadline(tokio::time::Instant::now().into_std(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        crate::group::shutdown::timer(
            deadline.saturating_duration_since(tokio::time::Instant::now().into_std()),
        )
    }

    fn wait_until(at: crate::AktorInstant) -> crate::message::LocalFuture<'static, ()> {
        crate::group::shutdown::timer_at_instant(at)
    }
}

#[cfg(aktor_browser_local)]
impl AktorGroupClock for Browser {
    type Deadline = crate::group::Instant;
    const EXECUTION: crate::AktorExecution = crate::AktorExecution::BrowserLocal;

    fn deadline(duration: Duration) -> Self::Deadline {
        crate::group::shutdown_deadline(crate::group::Instant::now(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        alloc::boxed::Box::pin(crate::group::shutdown::sleep_until(deadline))
    }

    fn wait_until(at: crate::AktorInstant) -> crate::message::LocalFuture<'static, ()> {
        Self::wait(at)
    }
}

#[cfg(aktor_std_thread)]
#[derive(Debug)]
pub struct Std;
#[cfg(aktor_std_thread)]
impl AktorGroupClock for Std {
    type Deadline = std::time::Instant;

    fn deadline(duration: Duration) -> Self::Deadline {
        crate::group::shutdown_deadline(std::time::Instant::now(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        Box::pin(crate::executor::sleep_until(deadline))
    }

    fn wait_until(at: crate::AktorInstant) -> crate::message::LocalFuture<'static, ()> {
        Self::wait(at)
    }
}
