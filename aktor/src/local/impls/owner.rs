use super::super::*;

impl<S> Owner<S> {
    pub async fn dispose_hooks(&mut self) {
        let hooks = core::mem::replace(&mut self.hooks, crate::local::hooks::CallHooks::NONE);
        #[cfg(feature = "std")]
        {
            let report = |payload: &Box<dyn std::any::Any + Send>| {
                self.inner.jobs.save_panic(crate::AktorPhase::Drop, payload);
            };

            let primary = crate::local::panic::discard_hooks(hooks, report);

            if let Some(payload) = primary {
                std::panic::resume_unwind(payload);
            }
        }
        #[cfg(not(feature = "std"))]
        drop(hooks);
    }
}
impl<S> Drop for Owner<S> {
    fn drop(&mut self) {
        #[cfg(feature = "std")]
        {
            let report = |payload: &Box<dyn std::any::Any + Send>| {
                self.inner
                    .report_panic(crate::AktorPhase::Drop, payload, true);
            };

            let hooks = core::mem::replace(&mut self.hooks, crate::local::hooks::CallHooks::NONE);
            let mut primary = crate::local::panic::discard_hooks(hooks, report);

            if let Some(payload) = &primary {
                report(payload);
            }

            let unfinished = self.inner.result.outcome.borrow().is_none();

            if unfinished
                && let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let failure = OwnerError::<()>::Cancelled.observed();
                    self.inner.cancelled();
                    self.inner.finish(Err(failure));
                }))
            {
                report(&payload);

                if primary.is_none() {
                    primary = Some(payload);
                } else {
                    self.inner.dispose_panic(payload);
                }
            }

            if let Some(payload) = primary {
                if std::thread::panicking() {
                    self.inner.dispose_panic(payload);
                } else {
                    self.inner.resume(payload);
                }
            }
        }
        #[cfg(not(feature = "std"))]
        if self.inner.result.outcome.borrow().is_none() {
            let failure = OwnerError::<()>::Cancelled.observed();
            self.inner.cancelled();
            self.inner.finish(Err(failure));
        }
    }
}
