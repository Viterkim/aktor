use alloc::boxed::Box;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use er::*;

/// After admission, a timeout stops the caller from waiting. Aktor still owns the operation.
#[derive(Er, Clone, Copy, PartialEq, Eq)]
pub struct AktorTimeoutError {
    pub duration: Duration,
}

#[cfg(not(target_family = "wasm"))]
type Timer = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
type Timer = Pin<Box<dyn Future<Output = ()>>>;

/// The timer starts when you begin awaiting this future.
pub struct AktorTimeout<F> {
    future: Pin<Box<F>>,
    duration: Duration,
    timer: Option<Timer>,
    clock: fn(Duration) -> Timer,
}
impl<F> AktorTimeout<F> {
    #[cfg(all(feature = "local", feature = "std_thread", not(target_family = "wasm")))]
    pub(crate) fn standard(future: F, duration: Duration) -> Self {
        Self::new(future, duration, standard_clock)
    }

    #[cfg(any(
        aktor_dedicated,
        feature = "bevy",
        all(feature = "tokio", feature = "local")
    ))]
    pub(crate) fn queued(future: F, duration: Duration) -> Self {
        #[cfg(target_family = "wasm")]
        {
            Self::browser(future, duration)
        }
        #[cfg(not(target_family = "wasm"))]
        {
            Self::new(future, duration, crate::group::shutdown::timer)
        }
    }

    #[cfg(all(
        any(
            all(feature = "tokio", feature = "local"),
            feature = "wasm_browser_workers",
            feature = "browser_local"
        ),
        target_family = "wasm",
        target_os = "unknown"
    ))]
    pub(crate) fn browser(future: F, duration: Duration) -> Self {
        Self::new(future, duration, |duration| {
            Box::pin(browser_sleep(duration))
        })
    }

    #[cfg(feature = "embassy")]
    pub(crate) fn local(future: F, duration: Duration) -> Self {
        Self::new(future, duration, |duration| {
            // Read the clock before the first poll of the wrapped future, its work counts too.
            let deadline = embassy_deadline(embassy_time::Instant::now(), duration);

            Box::pin(embassy_time::Timer::at(deadline))
        })
    }

    #[cfg(any(
        aktor_dedicated,
        feature = "embassy",
        feature = "bevy",
        all(
            target_family = "wasm",
            target_os = "unknown",
            any(
                all(feature = "tokio", feature = "local"),
                feature = "wasm_browser_workers",
                feature = "browser_local"
            )
        )
    ))]
    fn new(future: F, duration: Duration, clock: fn(Duration) -> Timer) -> Self {
        Self {
            future: Box::pin(future),
            duration,
            timer: None,
            clock,
        }
    }
}
impl<F: Future> Future for AktorTimeout<F> {
    type Output = Result<F::Output, AktorTimeoutError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let timer = this
            .timer
            .get_or_insert_with(|| (this.clock)(this.duration));

        let result = this.future.as_mut().poll(cx);

        if let Poll::Ready(value) = result {
            return Poll::Ready(Ok(value));
        }

        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(AktorTimeoutError {
                duration: this.duration,
            }));
        }

        Poll::Pending
    }
}

#[cfg(all(feature = "local", feature = "std_thread", not(target_family = "wasm")))]
fn standard_clock(duration: Duration) -> Timer {
    let deadline = crate::group::shutdown_deadline(std::time::Instant::now(), duration);

    Box::pin(crate::executor::sleep_until(deadline))
}

#[cfg(any(
    all(
        target_family = "wasm",
        target_os = "unknown",
        any(
            all(feature = "tokio", feature = "local"),
            feature = "wasm_browser_workers",
            feature = "browser_local"
        )
    ),
    all(test, feature = "tokio")
))]
pub(crate) fn browser_millis(duration: Duration) -> u32 {
    let millis = duration.as_nanos().div_ceil(1_000_000);
    millis.min(i32::MAX as u128) as u32
}

#[cfg(any(
    all(
        target_family = "wasm",
        target_os = "unknown",
        any(
            all(feature = "tokio", feature = "local"),
            feature = "wasm_browser_workers",
            feature = "browser_local"
        )
    ),
    all(test, feature = "tokio")
))]
fn browser_timer<F: Future<Output = ()>>(
    duration: Duration,
    mut schedule: impl FnMut(u32) -> F,
) -> impl Future<Output = ()> {
    // The first timer is armed right here, so the wait counts from this call and not from
    // whenever the returned future first gets polled.
    let mut remaining = duration;
    let mut chunk = browser_millis(remaining);
    let mut timer = schedule(chunk);

    async move {
        loop {
            timer.await;
            remaining = remaining.saturating_sub(Duration::from_millis(u64::from(chunk)));

            if remaining.is_zero() {
                return;
            }

            chunk = browser_millis(remaining);
            timer = schedule(chunk);
        }
    }
}

#[cfg(all(test, feature = "tokio"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn browser_delays() -> ErTest {
        let max = i32::MAX as u64;

        for (duration, expected) in [
            (Duration::ZERO, vec![0]),
            (Duration::from_nanos(1), vec![1]),
            (Duration::from_micros(1500), vec![2]),
            (Duration::from_millis(max), vec![max as u32]),
            (Duration::from_millis(max + 1), vec![max as u32, 1]),
            (
                Duration::from_millis(2 * max + 17),
                vec![max as u32, max as u32, 17],
            ),
        ] {
            let mut scheduled = Vec::new();

            browser_timer(duration, |chunk| {
                assert!(i32::try_from(chunk).is_ok());
                scheduled.push(chunk);
                core::future::ready(())
            })
            .await;
            assert_eq!(scheduled, expected);
        }

        Ok(())
    }
}

#[cfg(feature = "embassy")]
pub fn embassy_deadline(now: embassy_time::Instant, grace: Duration) -> embassy_time::Instant {
    let ticks = grace
        .as_nanos()
        .saturating_mul(u128::from(embassy_time::TICK_HZ))
        .div_ceil(1_000_000_000)
        .min(u128::from(u64::MAX)) as u64;

    embassy_time::Instant::from_ticks(now.as_ticks().saturating_add(ticks))
}

#[cfg(all(test, feature = "embassy"))]
mod embassy_tests {
    use super::*;
    use embassy_time::Instant;

    #[test]
    fn deadlines() -> ErTest {
        let now = Instant::from_ticks(17);

        assert_eq!(embassy_deadline(now, Duration::ZERO), now);
        assert_eq!(
            embassy_deadline(now, Duration::from_nanos(1)).as_ticks(),
            18
        );
        assert_eq!(
            embassy_deadline(now, Duration::from_secs(5)),
            now + embassy_time::Duration::from_secs(5)
        );
        assert_eq!(embassy_deadline(now, Duration::MAX).as_ticks(), u64::MAX);
        assert_eq!(
            embassy_deadline(Instant::from_ticks(u64::MAX - 1), Duration::from_secs(1)).as_ticks(),
            u64::MAX
        );

        Ok(())
    }
}

#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(
        all(feature = "tokio", feature = "local"),
        feature = "wasm_browser_workers",
        feature = "browser_local"
    )
))]
pub(crate) fn browser_sleep(duration: Duration) -> impl Future<Output = ()> {
    browser_timer(duration, gloo_timers::future::TimeoutFuture::new)
}
