use super::*;
#[cfg(aktor_works)]
use crate::work::Work;

impl<T> AktorLatestReader<T> {
    pub fn wait(&mut self) -> AktorWait<T> {
        self.shared
            .signal
            .wait(Until::Forever, || self.shared.read())
    }

    pub fn wait_for(&mut self, duration: Duration) -> AktorWait<T> {
        self.shared
            .signal
            .wait(Until::after(duration), || self.shared.read())
    }

    pub fn wait_until(&mut self, deadline: AktorInstant) -> AktorWait<T> {
        self.shared
            .signal
            .wait(Until::Exactly(deadline), || self.shared.read())
    }
}
impl AktorBell {
    /// Block until the bell rings. Returns false when the thread is stopped.
    #[must_use = "false means the thread was asked to stop"]
    pub fn wait(&mut self) -> bool {
        self.shared
            .wait(Until::Forever, || self.shared.read())
            .rang()
    }

    pub fn wait_for(&mut self, duration: Duration) -> AktorRang {
        self.shared
            .wait(Until::after(duration), || self.shared.read())
            .into()
    }

    pub fn wait_until(&mut self, deadline: AktorInstant) -> AktorRang {
        self.shared
            .wait(Until::Exactly(deadline), || self.shared.read())
            .into()
    }
}

/// Sleep for `duration`. Returns false if the thread is stopped.
#[must_use = "false means the thread was asked to stop"]
pub fn aktor_sleep(duration: Duration) -> bool {
    AktorBell::new().wait_for(duration) == AktorRang::TimedOut
}

/// Like [`aktor_sleep`] with a deadline, so the time you spend between sleeps doesn't add up.
#[must_use = "false means the thread was asked to stop"]
pub fn aktor_sleep_until(deadline: AktorInstant) -> bool {
    AktorBell::new().wait_until(deadline) == AktorRang::TimedOut
}

impl Bell {
    fn wait<T>(
        self: &Arc<Self>,
        until: Until,
        mut read: impl FnMut() -> Poll<AktorWait<T>>,
    ) -> AktorWait<T> {
        #[cfg(aktor_works)]
        let work = Work::current();
        #[cfg(aktor_browser_threads)]
        if !work.as_ref().is_some_and(|work| work.blocks()) {
            crate::js::refuse(
                "wait() would block the event loop. Use next().await, or wait in an aktor_thread.",
            );
        }

        let mut poll = || {
            #[cfg(aktor_works)]
            if work.as_ref().is_some_and(|work| work.is_cut()) {
                return Poll::Ready(AktorWait::Stopped);
            }

            #[cfg(aktor_works)]
            let result = match &work {
                Some(work) if work.stop.is_stopping() => self.read_on_stop(&mut read),
                Some(_) | None => read(),
            };
            #[cfg(not(aktor_works))]
            let result = read();

            if result.is_pending()
                && let Some(deadline) = until.deadline()
                && deadline <= AktorInstant::now()
            {
                return Poll::Ready(AktorWait::TimedOut);
            }

            result
        };

        if let Poll::Ready(result) = poll() {
            return result;
        }

        #[cfg(aktor_works)]
        if let Some(work) = &work {
            work.stop_bells.register(self);
        }

        loop {
            // Arm first so a send or stop between the poll and sleep wakes the reader.
            let armed = self.sleeping.arm();
            #[cfg(aktor_native_slots)]
            self.armed.swap(THREAD, Ordering::SeqCst);
            if let Poll::Ready(result) = poll() {
                return result;
            }

            #[cfg(aktor_works)]
            let cut = work.as_ref().and_then(|work| work.cut_at());
            #[cfg(not(aktor_works))]
            let cut = None;

            #[cfg(windows)]
            if let Until::Exactly(deadline) = until
                && cut.is_none_or(|cut| deadline <= cut)
            {
                armed.wait_exactly(deadline);
                continue;
            }
            armed.wait(until.deadline().into_iter().chain(cut).min());
        }
    }
}
