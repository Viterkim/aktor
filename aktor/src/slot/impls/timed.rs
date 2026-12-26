use super::*;
use core::{future::poll_fn, pin::pin};

impl<T> AktorSlotReader<T> {
    pub async fn next_for(&mut self, duration: Duration) -> AktorWait<T> {
        timed(
            &self.shared.signal,
            || self.shared.read(),
            Until::after(duration),
        )
        .await
    }

    pub async fn next_until(&mut self, deadline: AktorInstant) -> AktorWait<T> {
        timed(
            &self.shared.signal,
            || self.shared.read(),
            Until::Exactly(deadline),
        )
        .await
    }
}
impl AktorBell {
    pub async fn next_for(&mut self, duration: Duration) -> AktorRang {
        timed(&self.shared, || self.shared.read(), Until::after(duration))
            .await
            .into()
    }

    pub async fn next_until(&mut self, deadline: AktorInstant) -> AktorRang {
        timed(
            &self.shared,
            || self.shared.read(),
            Until::Exactly(deadline),
        )
        .await
        .into()
    }
}

#[cfg(all(windows, aktor_dedicated))]
fn head_start(until: Until) -> Duration {
    // Tokio's own timer is late on Windows anyway.
    #[cfg(aktor_tokio)]
    let on_tokio = tokio::runtime::Handle::try_current().is_ok();
    #[cfg(not(aktor_tokio))]
    let on_tokio = false;

    match until {
        Until::Exactly(_) if !on_tokio && native::Parker::current().has_alarm() => {
            aktor_alarm::TICK
        }
        Until::Forever | Until::About(_) | Until::Exactly(_) => Duration::ZERO,
    }
}

#[cfg(all(windows, aktor_dedicated))]
async fn awake<F: Future>(until: AktorInstant, next: F) -> Option<F::Output> {
    let mut next = pin!(next);

    // Don't wake ourselves in here, that rings the alarm every time and it's a system call.
    poll_fn(|cx| {
        loop {
            if let Poll::Ready(result) = next.as_mut().poll(cx) {
                return Poll::Ready(Some(result));
            }
            if AktorInstant::now() >= until {
                return Poll::Ready(None);
            }
            core::hint::spin_loop();
        }
    })
    .await
}

async fn timed<T>(
    bell: &Arc<Bell>,
    mut read: impl FnMut() -> Poll<AktorWait<T>>,
    until: Until,
) -> AktorWait<T> {
    #[cfg(all(windows, aktor_dedicated))]
    let head_start = head_start(until);
    let Some(until) = until.time() else {
        return Bell::next(bell, read).await;
    };

    let start_timer = || {
        #[cfg(all(windows, aktor_dedicated))]
        let until = until.checked_sub(head_start).unwrap_or(until);
        #[cfg(all(not(aktor_dedicated), any(aktor_browser, aktor_native_slots)))]
        let left = until.saturating_duration_since(AktorInstant::now());

        #[cfg(aktor_browser)]
        return crate::timeout::browser_sleep(left);
        #[cfg(aktor_dedicated)]
        return crate::group::shutdown::timer_at(until);
        #[cfg(all(
            feature = "embassy",
            aktor_native_slots,
            not(any(aktor_browser, aktor_dedicated))
        ))]
        return embassy_time::Timer::at(crate::timeout::embassy_deadline(
            embassy_time::Instant::now(),
            left,
        ));
        #[cfg(not(any(aktor_browser, aktor_native_slots)))]
        return embassy_time::Timer::at(until);
    };

    {
        let mut timer = pin!(None);
        let mut next = pin!(Bell::next(bell, &mut read));
        let result = poll_fn(|cx| {
            if let Poll::Ready(result) = next.as_mut().poll(cx) {
                return Poll::Ready(Some(result));
            }

            if timer.is_none() {
                timer.set(Some(start_timer()));
            }
            match timer.as_mut().as_pin_mut() {
                Some(timer) => timer.poll(cx).map(|()| None),
                None => Poll::Pending,
            }
        })
        .await;

        if let Some(result) = result {
            return result;
        }
    }

    #[cfg(all(windows, aktor_dedicated))]
    if !head_start.is_zero()
        && let Some(result) = awake(until, Bell::next(bell, &mut read)).await
    {
        return result;
    }

    // The timer can beat the queued wakeup or the turn we gave the browser to paint.
    match bell.check(&mut read) {
        Poll::Ready(result) => result,
        Poll::Pending => AktorWait::TimedOut,
    }
}
