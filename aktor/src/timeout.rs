#[cfg(aktor_browser)]
use crate::AktorWait;
#[cfg(any(aktor_browser, all(test, aktor_tokio)))]
use core::future::Future;
use core::time::Duration;
#[cfg(test)]
use er::*;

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

/// True when the time is over, false when your thread or task is stopped before that.
#[cfg(aktor_browser)]
#[must_use = "false says that you're stopped"]
pub async fn aktor_browser_sleep(duration: Duration) -> bool {
    until_cut(browser_sleep(duration)).await.rang()
}

/// Give the browser a turn between chunks of work. False when your thread or task is stopped.
#[cfg(aktor_browser)]
#[must_use = "false says that you're stopped"]
pub async fn aktor_browser_yield() -> bool {
    until_cut(crate::slot::yield_now()).await.rang()
}

/// Draw inside each `requestAnimationFrame` callback with its timestamp in milliseconds. Don't take the screen's
/// refresh rate from the time between callbacks, Chrome can tick at another screen's rate.
///
/// In a thread or a task it returns when that's stopped, on the page it runs until you drop the future. You get a JS
/// exception in an `aktor_thread` or when the browser refuses the request.
#[cfg(aktor_browser)]
pub async fn aktor_browser_frames(draw: impl FnMut(f64) + 'static) {
    #[cfg(aktor_browser_threads)]
    if crate::work::Work::current().is_some_and(|work| work.blocks()) {
        drop(draw);
        crate::js::refuse(
            "aktor_thread can't receive animation frames, nothing else runs on that thread. Use aktor_thread_async.",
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
        "aktor_thread can't wait for the browser, nothing else runs on that thread. Use aktor_thread_async, or `wait_for` on a bell.",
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
    struct Broke {
        payload: RefCell<Option<Box<dyn Any + Send>>>,
        told: Notify,
    }

    /// The browser calls `draw`, so we keep its panic and raise it when we're polled. When the work gets cut in that
    /// same frame nobody polls us again, and then the drop raises it.
    #[derive(Default)]
    struct Raises(Rc<Broke>);
    impl Drop for Raises {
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

        let raises = Raises::default();
        let broke = raises.0.clone();
        let callback = Closure::<dyn FnMut(f64) -> bool>::own_assert_unwind_safe(move |time| {
            #[cfg(aktor_works)]
            let _inside = work.as_ref().map(Work::enter);

            // A frame can still come after the cut, before the work gets polled.
            #[cfg(aktor_works)]
            if Work::is_cut_here() {
                return false;
            }

            if let Err(payload) = catch(|| draw(time)) {
                broke.payload.replace(Some(payload));
                broke.told.notify_one();
                return false;
            }

            #[cfg(aktor_works)]
            {
                !Work::is_cut_here()
            }
            #[cfg(not(aktor_works))]
            true
        });

        let _frames = Pending(start(&callback)?);
        raises.0.told.notified().await;
        drop(raises);
        pending().await
    }
}

#[cfg(aktor_browser)]
pub(crate) fn browser_sleep(duration: Duration) -> impl Future<Output = ()> {
    browser_timer(duration, gloo_timers::future::TimeoutFuture::new)
}
