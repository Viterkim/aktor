#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "browser_local"
))]
use crate::AktorTimeout;
#[cfg(any(
    feature = "embassy",
    all(feature = "std_thread", not(target_family = "wasm"))
))]
use alloc::boxed::Box;
#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "browser_local"
))]
use core::time::Duration;

#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "browser_local"
))]
/// Clock used for call admission and reply timeouts on a local executor.
pub trait AktorClock {
    fn timeout<F>(future: F, duration: Duration) -> AktorTimeout<F>;
}

#[cfg(feature = "tokio")]
pub struct Tokio;
#[cfg(feature = "tokio")]
impl AktorClock for Tokio {
    fn timeout<F>(future: F, duration: Duration) -> AktorTimeout<F> {
        // A TokioLocal handle can be awaited outside its runtime too.
        AktorTimeout::queued(future, duration)
    }
}

#[cfg(feature = "embassy")]
pub struct Embassy;
#[cfg(feature = "embassy")]
impl AktorClock for Embassy {
    fn timeout<F>(future: F, duration: Duration) -> AktorTimeout<F> {
        AktorTimeout::local(future, duration)
    }
}

#[cfg(all(
    feature = "browser_local",
    target_family = "wasm",
    target_os = "unknown"
))]
pub struct Browser;
#[cfg(all(
    feature = "browser_local",
    target_family = "wasm",
    target_os = "unknown"
))]
impl AktorClock for Browser {
    fn timeout<F>(future: F, duration: Duration) -> AktorTimeout<F> {
        AktorTimeout::browser(future, duration)
    }
}

/// The shutdown clock supplied by a custom local executor.
pub trait AktorGroupClock: 'static {
    type Deadline: Copy + PartialOrd;
    const EXECUTION: crate::AktorExecution = crate::AktorExecution::Local;

    fn deadline(duration: core::time::Duration) -> Self::Deadline;
    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()>;
}

#[cfg(feature = "embassy")]
impl AktorGroupClock for Embassy {
    type Deadline = embassy_time::Instant;
    const EXECUTION: crate::AktorExecution = crate::AktorExecution::EmbassyLocal;

    fn deadline(duration: core::time::Duration) -> Self::Deadline {
        crate::timeout::embassy_deadline(embassy_time::Instant::now(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        Box::pin(embassy_time::Timer::at(deadline))
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
impl AktorGroupClock for Tokio {
    type Deadline = std::time::Instant;

    fn deadline(duration: core::time::Duration) -> Self::Deadline {
        crate::group::shutdown_deadline(tokio::time::Instant::now().into_std(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        crate::group::shutdown::timer(
            deadline.saturating_duration_since(tokio::time::Instant::now().into_std()),
        )
    }
}

#[cfg(all(
    feature = "browser_local",
    target_family = "wasm",
    target_os = "unknown"
))]
impl AktorGroupClock for Browser {
    type Deadline = crate::group::Instant;
    const EXECUTION: crate::AktorExecution = crate::AktorExecution::BrowserLocal;

    fn deadline(duration: core::time::Duration) -> Self::Deadline {
        crate::group::shutdown_deadline(crate::group::Instant::now(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        alloc::boxed::Box::pin(crate::group::shutdown::sleep_until(deadline))
    }
}

#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
pub struct Std;
#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
impl AktorClock for Std {
    fn timeout<F>(future: F, duration: Duration) -> AktorTimeout<F> {
        AktorTimeout::standard(future, duration)
    }
}
#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
impl AktorGroupClock for Std {
    type Deadline = std::time::Instant;

    fn deadline(duration: Duration) -> Self::Deadline {
        crate::group::shutdown_deadline(std::time::Instant::now(), duration)
    }

    fn wait(deadline: Self::Deadline) -> crate::message::LocalFuture<'static, ()> {
        Box::pin(crate::executor::sleep_until(deadline))
    }
}
