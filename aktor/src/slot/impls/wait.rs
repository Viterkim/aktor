use super::*;
#[cfg(aktor_works)]
use crate::work::Work;

impl<T> AktorSlotReader<T> {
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
    /// True when it rang. `while bell.wait()` ends when your thread is stopped.
    #[must_use = "false says that you're stopped"]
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

impl Bell {
    fn wait<T>(
        self: &Arc<Self>,
        until: Until,
        mut read: impl FnMut() -> Poll<AktorWait<T>>,
    ) -> AktorWait<T> {
        #[cfg(aktor_works)]
        let work = Work::current();
        #[cfg(aktor_browser_threads)]
        if !work.as_ref().is_some_and(|work| work.blocks()) && !crate::threads::is_beside() {
            crate::js::refuse(
                "wait() would block the event loop. Use next().await, or wait in an aktor_thread.",
            );
        }

        let mut look = || {
            #[cfg(aktor_works)]
            if work.as_ref().is_some_and(|work| work.is_cut()) {
                return Poll::Ready(AktorWait::Stopped);
            }

            #[cfg(aktor_works)]
            let result = match &work {
                Some(work) if work.stop.is_stopping() => self.last(&mut read),
                Some(_) | None => read(),
            };
            #[cfg(not(aktor_works))]
            let result = read();

            match result {
                Poll::Pending
                    if until
                        .time()
                        .is_some_and(|until| until <= AktorInstant::now()) =>
                {
                    Poll::Ready(AktorWait::TimedOut)
                }
                result => result,
            }
        };

        if let Poll::Ready(result) = look() {
            return result;
        }

        #[cfg(aktor_works)]
        if let Some(work) = &work {
            work.waited_on.rings(self);
        }

        loop {
            // A send or a stop between this look and the sleep must still wake us.
            let armed = self.sleeping.arm();
            #[cfg(aktor_native_slots)]
            self.armed.swap(THREAD, Ordering::SeqCst);
            if let Poll::Ready(result) = look() {
                return result;
            }

            #[cfg(aktor_works)]
            let cut = work.as_ref().and_then(|work| work.cut_at());
            #[cfg(not(aktor_works))]
            let cut = None;

            #[cfg(windows)]
            if let Until::Exactly(until) = until
                && cut.is_none_or(|cut| until <= cut)
            {
                armed.wait_exactly(until);
                continue;
            }
            armed.wait(until.time().into_iter().chain(cut).min());
        }
    }
}
