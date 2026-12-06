use super::*;
use core::{
    pin::Pin,
    sync::atomic::Ordering,
    task::{Context, Poll},
};
use std::sync::PoisonError;

impl AktorStopping {
    pub fn is_stopping(&self) -> bool {
        match &self.0 {
            #[cfg(any(aktor_dedicated, feature = "bevy"))]
            Stop::Native(native) => native.is_stopping(),
            #[cfg(feature = "local")]
            Stop::Local(stop) => stop.flag.is_stopping(),
        }
    }

    pub async fn stopped(&mut self) {
        match &mut self.0 {
            #[cfg(any(aktor_dedicated, feature = "bevy"))]
            Stop::Native(native) => native.stopped().await,
            #[cfg(feature = "local")]
            Stop::Local(stop) => stop.flag.stopped().await,
        }
    }

    /// Wakes a blocking wait when the actor stops. Runs immediately if it already stopped.
    pub fn on_stop(&self, callback: impl FnOnce() + StopSend + 'static) -> AktorStopGuard {
        match &self.0 {
            #[cfg(any(aktor_dedicated, feature = "bevy"))]
            Stop::Native(native) => AktorStopGuard {
                _registered: Guard::Native {
                    _guard: native.on_stop(callback),
                },
            },
            #[cfg(feature = "local")]
            Stop::Local(stop) => {
                let guard = match stop.flag.on_stop(Box::new(callback)) {
                    Ok(id) => Some(LocalStopGuard {
                        stop: Arc::downgrade(stop),
                        id,
                    }),
                    Err(callback) => {
                        stop.contain(callback);
                        None
                    }
                };

                AktorStopGuard {
                    _registered: Guard::Local { _guard: guard },
                }
            }
        }
    }
}

#[cfg(feature = "local")]
impl Drop for LocalStopGuard {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.upgrade() {
            let removed = stop.flag.unregister(self.id);
            stop.contain(|| drop(removed));
        }
    }
}

impl StopFlag {
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    pub fn stopped(&self) -> impl Future<Output = ()> + '_ {
        StopWait {
            flag: self,
            id: None,
        }
    }

    /// Keeps `callback` for the close. Once closed it comes straight back, for the caller to run.
    pub fn on_stop(&self, callback: Callback) -> Result<usize, Callback> {
        let mut waits = self.lock();

        if self.is_stopping() {
            return Err(callback);
        }

        let id = waits.next;
        waits.next += 1;
        waits.callbacks.insert(id, callback);
        Ok(id)
    }

    /// Takes a callback back out. The caller drops it, a destructor is user code.
    pub fn unregister(&self, id: usize) -> Option<Callback> {
        self.lock().callbacks.remove(&id)
    }

    /// Closes the flag once and hands back the stop waits to wake. Callbacks stay put, the owner
    /// takes them one at a time with `next_callback`, so a guard dropped meanwhile still takes
    /// its own back out.
    pub fn close(&self) -> Option<Vec<Waker>> {
        // Closed stays closed, so a second close needs no lock.
        if self.is_stopping() {
            return None;
        }

        let mut waits = self.lock();

        if self.stopping.swap(true, Ordering::AcqRel) {
            return None;
        }

        let waiting = core::mem::take(&mut waits.waiting);
        Some(waiting.into_iter().map(|(_, waker)| waker).collect())
    }

    pub fn next_callback(&self) -> Option<Callback> {
        self.lock()
            .callbacks
            .pop_first()
            .map(|(_, callback)| callback)
    }

    #[cfg(aktor_dedicated)]
    pub fn has_callbacks(&self) -> bool {
        !self.lock().callbacks.is_empty()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Waits> {
        // Nothing runs user code while the lock is held, a poisoned lock still has the waits.
        self.waits.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(feature = "local")]
impl LocalStop {
    /// Runs a callback, or drops one, for this owner. A panic is the owner's to report, it takes
    /// it on its next poll, close or finish. Once it finished there's no report left, the panic
    /// goes where a late group failure goes.
    pub fn contain(&self, action: impl FnOnce()) {
        let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(action)) else {
            return;
        };

        let mut caught = self.caught();
        if !caught.finished {
            caught.panics.push(payload);
            self.pending.store(true, Ordering::Release);
            return;
        }

        let owner = caught.owner.clone();
        drop(caught);
        let owner = owner.as_ref();
        crate::report::report_late_panic(owner, crate::AktorPhase::Background, &payload);
        crate::panic::dispose_with(payload, |payload| {
            crate::report::report_late_panic(owner, crate::AktorPhase::Drop, payload);
        });
    }

    pub fn set_owner(&self, name: String, kind: crate::AktorExecution) {
        self.caught().owner = Some((name, kind));
    }

    /// The panics caught for this owner since it last asked.
    pub fn take_caught(&self) -> Vec<Box<dyn core::any::Any + Send>> {
        if !self.pending.load(Ordering::Acquire) {
            return Vec::new();
        }

        let mut caught = self.caught();
        self.pending.store(false, Ordering::Release);
        core::mem::take(&mut caught.panics)
    }

    /// The owner is publishing its result: the last caught panics, later ones go late.
    pub fn finish(&self) -> Vec<Box<dyn core::any::Any + Send>> {
        let mut caught = self.caught();
        caught.finished = true;
        self.pending.store(false, Ordering::Release);
        core::mem::take(&mut caught.panics)
    }

    fn caught(&self) -> std::sync::MutexGuard<'_, Caught> {
        // Nothing runs user code while the lock is held, a poisoned lock still has the panics.
        self.caught.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Future for StopWait<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.flag.is_stopping() {
            return Poll::Ready(());
        }

        let waker = cx.waker().clone();
        let replaced = {
            let mut waits = self.flag.lock();

            // The close took every waker under this lock, so a stop can't slip between.
            if self.flag.is_stopping() {
                return Poll::Ready(());
            }

            let slot = self
                .id
                .and_then(|id| waits.waiting.iter_mut().find(|(entry, _)| *entry == id));
            match slot {
                Some((_, slot)) => Some(core::mem::replace(slot, waker)),
                None => {
                    let id = waits.next;
                    waits.next += 1;
                    waits.waiting.push((id, waker));
                    self.id = Some(id);
                    None
                }
            }
        };

        drop(replaced);
        Poll::Pending
    }
}

impl Drop for StopWait<'_> {
    fn drop(&mut self) {
        let Some(id) = self.id else {
            return;
        };

        let removed = {
            let mut waits = self.flag.lock();
            let at = waits.waiting.iter().position(|(entry, _)| *entry == id);
            at.map(|at| waits.waiting.swap_remove(at))
        };

        drop(removed);
    }
}
