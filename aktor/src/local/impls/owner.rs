use super::super::*;

impl Owner {
    pub fn dispose_hooks(&mut self) {
        let hooks = core::mem::replace(&mut self.hooks, hooks::CallHooks::NONE);
        self.dispose(hooks);
    }

    pub fn dispose_intervals(&mut self) {
        use hooks::Intervals;

        let intervals = match &mut self.hooks.intervals {
            Intervals::Tasks(tasks) => Intervals::Tasks(core::mem::take(tasks)),
            #[cfg(aktor_cross_core)]
            Intervals::OnOwner(timers) => Intervals::OnOwner(core::mem::take(timers)),
        };
        self.dispose(hooks::CallHooks {
            intervals,
            ..hooks::CallHooks::NONE
        });
    }

    fn dispose(&self, hooks: hooks::CallHooks<dyn core::any::Any>) {
        #[cfg(feature = "std")]
        {
            let report = |payload: &Box<dyn std::any::Any + Send>| {
                self.inner.save_panic(crate::AktorPhase::Drop, payload);
            };

            let primary = crate::local::panic::discard_hooks(hooks, report);

            if let Some(payload) = primary {
                crate::panic::resume(payload);
            }
        }
        #[cfg(not(feature = "std"))]
        drop(hooks);
    }
}
impl Drop for Owner {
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

            let unfinished = self.inner.completion.result.get().is_none();

            if unfinished
                && let Err(payload) = crate::panic::catch(|| {
                    let failure = OwnerError::Cancelled.observed();
                    self.inner.cancelled();
                    self.inner.finish(Err(failure));
                })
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
        if self.inner.completion.result.get().is_none() {
            let failure = OwnerError::Cancelled.observed();
            self.inner.cancelled();
            self.inner.finish(Err(failure));
        }
    }
}
