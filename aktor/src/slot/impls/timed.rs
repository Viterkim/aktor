use super::*;
use core::{future::poll_fn, pin::pin, time::Duration};

impl<T> AktorNewest<T> {
    pub async fn next_for(&mut self, duration: Duration) -> AktorWait<T> {
        timed(&self.shared.signal, || self.shared.read(), duration).await
    }
}
impl AktorBell {
    pub async fn next_for(&mut self, duration: Duration) -> AktorWait {
        timed(&self.shared.signal, || self.shared.read(), duration).await
    }
}

async fn timed<T>(
    signal: &Signal,
    mut read: impl FnMut() -> Poll<Option<T>>,
    duration: Duration,
) -> AktorWait<T> {
    if duration == Duration::MAX {
        return signal
            .next(read)
            .await
            .map_or(AktorWait::Stopped, AktorWait::Ready);
    }

    #[cfg(aktor_browser)]
    let timer = crate::timeout::browser_sleep(duration);
    #[cfg(aktor_dedicated)]
    let timer = crate::group::shutdown::timer(duration);
    #[cfg(all(feature = "embassy", not(any(aktor_browser, aktor_dedicated))))]
    let timer = embassy_time::Timer::at(crate::timeout::embassy_deadline(
        embassy_time::Instant::now(),
        duration,
    ));

    {
        let mut timer = pin!(timer);
        let mut next = pin!(signal.next(&mut read));
        let result = poll_fn(|cx| {
            if let Poll::Ready(value) = next.as_mut().poll(cx) {
                return Poll::Ready(Some(value));
            }

            timer.as_mut().poll(cx).map(|()| None)
        })
        .await;

        if let Some(value) = result {
            return value.map_or(AktorWait::Stopped, AktorWait::Ready);
        }
    }

    // The timer can beat the queued wakeup or the turn we gave the browser to paint.
    match signal.check(&mut read) {
        Poll::Ready(Some(value)) => AktorWait::Ready(value),
        Poll::Ready(None) => AktorWait::Stopped,
        Poll::Pending => AktorWait::TimedOut,
    }
}
