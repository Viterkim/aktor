use super::*;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
use crate::threads::lock::guard;
use core::{
    pin::Pin,
    sync::atomic::Ordering,
    task::{Context, Poll},
};

#[cfg(not(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
)))]
fn guard<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl AktorStopping {
    pub fn is_stopping(&self) -> bool {
        match &self.0 {
            #[cfg(any(aktor_dedicated, feature = "bevy"))]
            Stop::Native(native) => native.is_stopping(),
            #[cfg(feature = "local")]
            Stop::Local(stop) => stop.flag.is_stopping(),
        }
    }

    pub async fn stopped(&self) {
        match &self.0 {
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

    pub fn unregister(&self, id: usize) -> Option<Callback> {
        self.lock().callbacks.remove(&id)
    }

    pub fn close(&self) -> Option<Vec<Waker>> {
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
        guard(&self.waits)
    }
}

#[cfg(feature = "local")]
impl LocalStop {
    #[cfg(all(aktor_browser, feature = "wasm_browser_worker_server"))]
    pub fn stop_worker(self: &Arc<Self>) {
        let Some(waiting) = self.flag.close() else {
            return;
        };

        WORKER.sync_scope(self.clone(), || {
            while let Some(callback) = self.flag.next_callback() {
                self.contain(callback);
            }
            for waker in waiting {
                self.contain(|| waker.wake());
            }
        });
    }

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

    pub fn take_caught(&self) -> Vec<Box<dyn core::any::Any + Send>> {
        if !self.pending.load(Ordering::Acquire) {
            return Vec::new();
        }

        let mut caught = self.caught();
        self.pending.store(false, Ordering::Release);
        core::mem::take(&mut caught.panics)
    }

    pub fn finish(&self) -> Vec<Box<dyn core::any::Any + Send>> {
        let mut caught = self.caught();
        caught.finished = true;
        self.pending.store(false, Ordering::Release);
        core::mem::take(&mut caught.panics)
    }

    fn caught(&self) -> std::sync::MutexGuard<'_, Caught> {
        guard(&self.caught)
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
