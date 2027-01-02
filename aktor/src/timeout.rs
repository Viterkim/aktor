#[cfg(aktor_browser)]
use crate::AktorWait;
use core::future::Future;
use core::time::Duration;
#[cfg(all(test, any(feature = "embassy", aktor_tokio)))]
use er::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum AktorWaited<T> {
    Ready(T),
    TimedOut,
    /// The current thread or task was stopped.
    Stopped,
}

/// Sleep for `duration`. A stop request doesn't shorten the delay.
pub async fn aktor_delay(duration: Duration) {
    #[cfg(aktor_browser_threads)]
    crate::work::Work::needs_event_loop("Use aktor_sleep in a blocking browser thread.");

    #[cfg(aktor_browser)]
    browser_sleep(duration).await;

    #[cfg(aktor_dedicated)]
    {
        use crate::group::shutdown::{MAX_DELAY, timer};

        let mut remaining = duration;
        while remaining > MAX_DELAY {
            timer(MAX_DELAY).await;
            remaining -= MAX_DELAY;
        }
        timer(remaining).await;
    }

    #[cfg(not(aktor_shared_group))]
    {
        use embassy_time::{Instant, Timer};

        Timer::at(embassy_deadline(Instant::now(), duration)).await;
    }
}

/// Wait up to `limit`. Pass `&mut reply` or `&mut closing` to keep waiting after a timeout.
pub async fn aktor_wait_for<F: Future>(limit: Duration, future: F) -> AktorWaited<F::Output> {
    let wait = wait_for(limit, future);

    #[cfg(feature = "local")]
    {
        let mut wait = core::pin::pin!(wait);
        let mut waited = false;

        core::future::poll_fn(|cx| {
            if let Some(cut) = crate::local::work::poll_cut(cx, waited) {
                return cut.map(|()| AktorWaited::Stopped);
            }

            waited = true;
            wait.as_mut().poll(cx)
        })
        .await
    }

    #[cfg(not(feature = "local"))]
    wait.await
}

#[cfg(aktor_shared_group)]
async fn wait_for<F: Future>(limit: Duration, future: F) -> AktorWaited<F::Output> {
    use crate::group;
    #[cfg(aktor_works)]
    use crate::work::Work;

    #[cfg(aktor_browser_threads)]
    Work::needs_event_loop("Use wait_for on a bell or aktor_latest in a blocking browser thread.");

    let deadline = group::shutdown_deadline(crate::AktorInstant::now(), limit);
    let mut future = core::pin::pin!(future);
    let wait = core::future::poll_fn(|cx| crate::turn::poll_limited(|| future.as_mut().poll(cx)));

    let bounded = group::shutdown::bounded(deadline, wait);
    #[cfg(aktor_works)]
    let answer = Work::unless_cut(bounded).await;
    #[cfg(not(aktor_works))]
    let answer = Some(bounded.await);

    match answer {
        Some(Some(value)) => AktorWaited::Ready(value),
        Some(None) => AktorWaited::TimedOut,
        None => AktorWaited::Stopped,
    }
}

#[cfg(all(feature = "embassy", not(aktor_shared_group)))]
async fn wait_for<F: Future>(limit: Duration, future: F) -> AktorWaited<F::Output> {
    use core::{pin::pin, task::Poll};
    use embassy_time::{Instant, Timer};

    let mut timer = pin!(Timer::at(embassy_deadline(Instant::now(), limit)));
    let mut future = pin!(future);

    core::future::poll_fn(|cx| {
        if let Poll::Ready(value) = future.as_mut().poll(cx) {
            return Poll::Ready(AktorWaited::Ready(value));
        }
        timer.as_mut().poll(cx).map(|()| AktorWaited::TimedOut)
    })
    .await
}

#[cfg(any(aktor_browser, all(test, aktor_tokio)))]
pub(crate) fn browser_millis(duration: Duration) -> u32 {
    let millis = duration.as_nanos().div_ceil(1_000_000);
    millis.min(i32::MAX as u128) as u32
}

#[cfg(any(aktor_browser, all(test, aktor_tokio)))]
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

#[cfg(all(test, aktor_tokio))]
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

        assert_eq!(
            embassy_deadline(now, Duration::from_nanos(1)).as_ticks(),
            18
        );
        assert_eq!(embassy_deadline(now, Duration::MAX).as_ticks(), u64::MAX);

        Ok(())
    }
}

/// Returns `true` after `duration`, `false` if the thread or task gets cut first.
#[cfg(aktor_browser)]
#[must_use = "false means a stop interrupted the wait"]
pub async fn aktor_browser_sleep(duration: Duration) -> bool {
    until_cut(browser_sleep(duration)).await.rang()
}

/// Yield to the browser between chunks of work. Returns `false` if the thread or task gets cut.
#[cfg(aktor_browser)]
#[must_use = "false means a stop interrupted the wait"]
pub async fn aktor_browser_yield() -> bool {
    until_cut(crate::slot::yield_now()).await.rang()
}

/// Draw on each `requestAnimationFrame`. The timestamp is in milliseconds. Don't infer the screen's
/// refresh rate from it, Chrome can use another screen's rate.
///
/// Runs until you drop the future or the thread or task gets cut. Throws a JS exception
/// on a blocked worker or if the browser refuses the request.
#[cfg(aktor_browser)]
pub async fn aktor_browser_frames(draw: impl FnMut(f64) + 'static) {
    #[cfg(aktor_browser_threads)]
    if crate::work::Work::current().is_some_and(|work| work.blocks()) {
        drop(draw);
        crate::js::refuse(
            "A blocked worker cannot process animation frames. Pass an async function to `aktor_task`.",
        );
    }

    if let AktorWait::Ready(Err(error)) = until_cut(frame::run(draw)).await {
        wasm_bindgen::throw_val(error);
    }
}

#[cfg(aktor_browser)]
async fn until_cut<F: Future>(wait: F) -> AktorWait<F::Output> {
    #[cfg(aktor_browser_threads)]
    crate::work::Work::needs_event_loop(
        "A blocked worker cannot process browser events. Pass an async function to `aktor_task` or use `wait_for` on a bell.",
    );

    #[cfg(aktor_works)]
    {
        let waited = crate::work::Work::unless_cut(wait).await;
        waited.map_or(AktorWait::Stopped, AktorWait::Ready)
    }

    #[cfg(not(aktor_works))]
    AktorWait::Ready(wait.await)
}

#[cfg(aktor_browser)]
mod frame {
    use crate::panic::catch;
    #[cfg(aktor_works)]
    use crate::work::Work;
    use alloc::rc::Rc;
    use core::{any::Any, cell::RefCell, future::pending};
    use tokio::sync::Notify;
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

    #[derive(Default)]
    struct FramePanic {
        payload: RefCell<Option<Box<dyn Any + Send>>>,
        ready: Notify,
    }

    // Resume in Drop or a cut before the next poll can swallow a panic from `draw`.
    #[derive(Default)]
    struct ResumeOnDrop(Rc<FramePanic>);
    impl Drop for ResumeOnDrop {
        fn drop(&mut self) {
            let payload = self.0.payload.take();
            if let Some(payload) = payload
                && !std::thread::panicking()
            {
                crate::panic::resume(payload);
            }
        }
    }

    pub async fn run(mut draw: impl FnMut(f64) + 'static) -> Result<(), JsValue> {
        #[cfg(aktor_works)]
        let work = Work::current();

        let guard = ResumeOnDrop::default();
        let panic = guard.0.clone();
        let callback = Closure::<dyn FnMut(f64) -> bool>::own_assert_unwind_safe(move |time| {
            #[cfg(aktor_works)]
            let _inside = work.as_ref().map(Work::enter);

            #[cfg(aktor_works)]
            if Work::current_is_cut() {
                return false;
            }

            if let Err(payload) = catch(|| draw(time)) {
                panic.payload.replace(Some(payload));
                panic.ready.notify_one();
                return false;
            }

            #[cfg(aktor_works)]
            {
                !Work::current_is_cut()
            }
            #[cfg(not(aktor_works))]
            true
        });

        let _frames = Pending(start(&callback)?);
        guard.0.ready.notified().await;
        drop(guard);
        pending().await
    }
}

#[cfg(aktor_browser)]
pub(crate) fn browser_sleep(duration: Duration) -> impl Future<Output = ()> {
    browser_timer(duration, gloo_timers::future::TimeoutFuture::new)
}
