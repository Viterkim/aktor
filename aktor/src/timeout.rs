use alloc::boxed::Box;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use er::*;

/// Once the call is queued, a timeout only stops you from waiting for the reply. The call can still run.
#[derive(Er, Clone, Copy, PartialEq, Eq)]
pub struct AktorTimeoutError {
    pub duration: Duration,
}

#[cfg(not(target_family = "wasm"))]
type Timer = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
type Timer = Pin<Box<dyn Future<Output = ()>>>;

/// The timer starts when you begin awaiting this future.
#[must_use = "futures do nothing unless you await or poll them"]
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

    #[cfg(aktor_browser)]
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

    #[cfg(any(aktor_dedicated, feature = "embassy", feature = "bevy", aktor_browser))]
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

        // Let `end` handle the timeout even when the actor it called has crashed.
        #[cfg(feature = "std")]
        let result = crate::turn::Turn::default().poll(|| this.future.as_mut().poll(cx));
        #[cfg(not(feature = "std"))]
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

#[cfg(any(aktor_browser, all(test, feature = "tokio")))]
pub(crate) fn browser_millis(duration: Duration) -> u32 {
    let millis = duration.as_nanos().div_ceil(1_000_000);
    millis.min(i32::MAX as u128) as u32
}

#[cfg(any(aktor_browser, all(test, feature = "tokio")))]
fn browser_timer<F: Future<Output = ()>>(
    duration: Duration,
    mut schedule: impl FnMut(u32) -> F,
) -> impl Future<Output = ()> {
    // Arm the first timer outside the async block so the wait starts at this call.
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

/// On the page it's always `Running`.
#[cfg(aktor_browser)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "return when the thread is stopping"]
pub enum AktorThreadState {
    Running,
    Stopping,
}

#[cfg(aktor_browser)]
pub async fn aktor_browser_sleep(duration: Duration) -> AktorThreadState {
    thread_state(browser_sleep(duration)).await
}

/// Give the browser a turn between chunks of work.
#[cfg(aktor_browser)]
pub async fn aktor_browser_yield() -> AktorThreadState {
    thread_state(crate::slot::yield_now()).await
}

#[cfg(aktor_browser)]
async fn thread_state(wait: impl Future<Output = ()>) -> AktorThreadState {
    match until_stopped(wait).await {
        Some(()) => AktorThreadState::Running,
        None => AktorThreadState::Stopping,
    }
}

/// Draw inside each `requestAnimationFrame` callback with its timestamp in milliseconds.
/// You can't tell the screen's refresh rate from the time between callbacks,
/// because Chrome can tick at another screen's rate.
///
/// Start the drawing worker from the page with `EventLoop`. The loop returns when
/// you stop the worker. On the page it runs until you drop the future.
/// You get a JS exception in a `Blocking` body or when the browser refuses the
/// request, as Chromium can in nested workers.
#[cfg(aktor_browser)]
pub async fn aktor_browser_frames(draw: impl FnMut(f64) + 'static) {
    #[cfg(aktor_browser_threads)]
    if crate::threads::blocking() {
        drop(draw);
        wasm_bindgen::throw_str("Blocking can't receive animation frames. Use EventLoop.");
    }

    if let Some(Err(error)) = until_stopped(frame::run(draw)).await {
        wasm_bindgen::throw_val(error);
    }
}

#[cfg(aktor_browser)]
async fn until_stopped<F: Future>(wait: F) -> Option<F::Output> {
    #[cfg(aktor_browser_threads)]
    if let Some(stop) = crate::threads::current_stop() {
        return tokio::select! {
            biased;
            _ = stop.stopped() => None,
            value = wait => Some(value),
        };
    }

    Some(wait.await)
}

#[cfg(aktor_browser)]
mod frame {
    #[cfg(aktor_browser_threads)]
    use crate::threads::{AktorThreadStop, current_stop};
    use core::future::pending;
    use wasm_bindgen::prelude::*;

    #[wasm_bindgen(inline_js = r#"
export function startFrames(draw) {
    const frames = { id: requestAnimationFrame(frame) };

    function frame(time) {
        if (draw(time) && frames.id !== null) frames.id = requestAnimationFrame(frame);
    }

    return frames;
}

export function cancelFrames(frames) {
    cancelAnimationFrame(frames.id);
    frames.id = null;
}
"#)]
    extern "C" {
        #[wasm_bindgen(catch, js_name = startFrames)]
        fn start(draw: &Closure<dyn FnMut(f64) -> bool>) -> Result<JsValue, JsValue>;

        #[wasm_bindgen(js_name = cancelFrames)]
        fn cancel(frames: &JsValue);
    }

    struct Pending(JsValue);
    impl Drop for Pending {
        fn drop(&mut self) {
            cancel(&self.0);
        }
    }

    pub async fn run(mut draw: impl FnMut(f64) + 'static) -> Result<(), JsValue> {
        #[cfg(aktor_browser_threads)]
        let stop = current_stop();

        let callback = Closure::<dyn FnMut(f64) -> bool>::new(move |time| {
            #[cfg(aktor_browser_threads)]
            let stopping = || stop.as_ref().is_some_and(AktorThreadStop::is_stopping);
            #[cfg(not(aktor_browser_threads))]
            let stopping = || false;

            // The frame can arrive before the executor polls stop.stopped() again.
            if stopping() {
                return false;
            }

            draw(time);
            !stopping()
        });

        let _frames = Pending(start(&callback)?);
        pending().await
    }
}

#[cfg(aktor_browser)]
pub(crate) fn browser_sleep(duration: Duration) -> impl Future<Output = ()> {
    browser_timer(duration, gloo_timers::future::TimeoutFuture::new)
}
