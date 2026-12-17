use super::*;
#[cfg(aktor_browser_threads)]
use crate::group::Instant;
use core::time::Duration;
#[cfg(not(target_family = "wasm"))]
use std::time::Instant;

impl<T> AktorNewest<T> {
    pub fn wait(&mut self) -> Option<T> {
        self.shared.signal.wait(None, || self.shared.read()).value()
    }

    pub fn wait_for(&mut self, duration: Duration) -> AktorWait<T> {
        self.shared
            .signal
            .wait(Some(duration), || self.shared.read())
    }
}
impl AktorBell {
    #[must_use = "use `while bell.wait()` so the loop ends when the thread stops"]
    pub fn wait(&mut self) -> bool {
        self.shared
            .signal
            .wait(None, || self.shared.read())
            .value()
            .is_some()
    }

    pub fn wait_for(&mut self, duration: Duration) -> AktorWait {
        self.shared
            .signal
            .wait(Some(duration), || self.shared.read())
    }
}
impl<T> AktorWait<T> {
    fn value(self) -> Option<T> {
        match self {
            Self::Ready(value) => Some(value),
            Self::TimedOut | Self::Stopped => None,
        }
    }
}
impl Signal {
    fn wait<T>(
        &self,
        timeout: Option<Duration>,
        mut read: impl FnMut() -> Poll<Option<T>>,
    ) -> AktorWait<T> {
        let timeout = timeout.filter(|&time| time != Duration::MAX);
        let start = timeout.map(|_| Instant::now());

        #[cfg(aktor_native_slots)]
        match read() {
            Poll::Ready(value) => return value.map_or(AktorWait::Stopped, AktorWait::Ready),
            Poll::Pending if timeout == Some(Duration::ZERO) => return AktorWait::TimedOut,
            Poll::Pending => {}
        }

        loop {
            #[cfg(aktor_browser_threads)]
            if Sleeper::is_stopping() {
                return AktorWait::Stopped;
            }

            // A send between the last check and sleep must still wake us.
            let armed = self.sleeping.arm();
            let remaining = timeout.zip(start).map(|(duration, start)| {
                duration.saturating_sub(Instant::now().saturating_duration_since(start))
            });

            if let Poll::Ready(value) = read() {
                return value.map_or(AktorWait::Stopped, AktorWait::Ready);
            }
            if remaining == Some(Duration::ZERO) {
                return AktorWait::TimedOut;
            }

            armed.wait(remaining);
        }
    }
}
