use super::*;
use crate::lock::lock;
#[cfg(any(aktor_works, feature = "local"))]
use crate::waker::Payload;
#[cfg(any(aktor_works, aktor_worker_server))]
use crate::waker::wake_all;
use core::{
    pin::Pin,
    sync::atomic::Ordering,
    task::{Context, Poll},
};

impl AktorStopping {
    #[cfg(aktor_works)]
    pub(crate) fn of(work: std::sync::Arc<crate::work::Work>) -> Self {
        Self(Stop::Work(work))
    }

    pub fn is_stopping(&self) -> bool {
        match &self.0 {
            #[cfg(any(aktor_threads, feature = "bevy"))]
            Stop::Native(native) => native.is_stopping(),
            #[cfg(feature = "local")]
            Stop::Local(stop) => stop.flag.is_stopping(),
            #[cfg(aktor_works)]
            Stop::Work(work) => work.stop.is_stopping(),
        }
    }

    pub async fn stopped(&self) {
        match &self.0 {
            #[cfg(any(aktor_threads, feature = "bevy"))]
            Stop::Native(native) => native.stopped().await,
            #[cfg(feature = "local")]
            Stop::Local(stop) => stop.flag.stopped().await,
            #[cfg(aktor_works)]
            Stop::Work(work) => work.stop.stopped().await,
        }
    }

    /// Wake a blocking wait from this callback. It runs right away when the stop came before it, and once somebody
    /// asked for the stop it runs even if you drop the guard. `end` waits for it.
    ///
    /// In the browser this panics in an `aktor_thread`, because nothing else runs on that thread. A wait on a bell or a
    /// slot hears the stop by itself there, or use `aktor_thread_async`.
    pub fn on_stop(&self, callback: impl FnOnce() + StopSend + 'static) -> AktorStopGuard {
        match &self.0 {
            #[cfg(any(aktor_threads, feature = "bevy"))]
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
            #[cfg(aktor_works)]
            Stop::Work(work) => AktorStopGuard {
                _registered: Guard::Work {
                    _guard: work_stop(work, callback),
                },
            },
        }
    }
}

#[cfg(aktor_works)]
fn work_stop(
    work: &std::sync::Arc<crate::work::Work>,
    callback: impl FnOnce() + StopSend + 'static,
) -> Option<WorkStopGuard> {
    #[cfg(aktor_browser_threads)]
    if work.blocks() {
        panic!(
            "on_stop can't run in aktor_thread in the browser, nothing else runs on that thread. A wait on a bell or a slot hears the stop by itself."
        );
    }

    #[cfg(all(target_family = "wasm", not(feature = "bevy")))]
    let callback = crate::kept::stays(callback);
    match work.stop.on_stop(Box::new(callback)) {
        Ok(id) => Some(WorkStopGuard {
            work: std::sync::Arc::downgrade(work),
            id,
        }),
        Err(callback) => {
            work.contain(crate::AktorAt::OnStop, callback);
            None
        }
    }
}
#[cfg(aktor_works)]
impl Drop for WorkStopGuard {
    fn drop(&mut self) {
        if let Some(work) = self.work.upgrade() {
            let removed = work.stop.unregister(self.id);
            work.contain(crate::AktorAt::Drop, || drop(removed));
        }
    }
}

#[cfg(all(feature = "local", aktor_works))]
impl Drop for Aside {
    fn drop(&mut self) {
        drop(swap(self.0.take()));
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

impl<C> Default for StopFlag<C> {
    fn default() -> Self {
        Self {
            stopping: AtomicBool::new(false),
            waits: crate::lock::new(Waits {
                waiting: Few::default(),
                callbacks: BTreeMap::new(),
                next: 0,
            }),
        }
    }
}
impl<C> StopFlag<C> {
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    pub fn stopped(&self) -> impl Future<Output = ()> + '_ {
        StopWait {
            flag: self,
            id: None,
        }
    }

    /// The flag only wakes you once. Pass the same `id` again, that's how your new waker replaces the old one.
    pub fn listen(&self, id: &mut Option<usize>, cx: &Context<'_>) -> Poll<()> {
        if self.is_stopping() {
            return Poll::Ready(());
        }

        let waker = Theirs::of(cx);
        let replaced = {
            let mut waits = self.lock();

            // The wakers get drained under this same lock, so we can't miss a stop between the check and registering.
            if self.is_stopping() {
                return Poll::Ready(());
            }

            let slot = id.and_then(|id| waits.waiting.iter_mut().find(|(entry, _)| *entry == id));
            match slot {
                Some((_, slot)) => Some(core::mem::replace(slot, waker)),
                None => {
                    let next = waits.next;
                    waits.next += 1;
                    waits.waiting.push((next, waker));
                    *id = Some(next);
                    None
                }
            }
        };

        drop(replaced);
        Poll::Pending
    }

    pub fn forget(&self, id: Option<usize>) {
        let Some(id) = id else {
            return;
        };

        let removed = self.lock().waiting.remove(|(entry, _)| *entry == id);

        drop(removed);
    }

    #[cfg(aktor_works)]
    pub fn raise(&self, caught: impl FnMut(Payload)) -> bool {
        let Some(waiting) = self.close() else {
            return false;
        };

        wake_all(waiting, caught);
        true
    }

    pub fn on_stop(&self, callback: C) -> Result<usize, C> {
        let mut waits = self.lock();

        if self.is_stopping() {
            return Err(callback);
        }

        let id = waits.next;
        waits.next += 1;
        waits.callbacks.insert(id, callback);
        Ok(id)
    }

    pub fn unregister(&self, id: usize) -> Option<C> {
        let mut waits = self.lock();
        if self.is_stopping() {
            return None;
        }

        waits.callbacks.remove(&id)
    }

    pub fn close(&self) -> Option<impl Iterator<Item = Theirs> + use<C>> {
        if self.is_stopping() {
            return None;
        }

        let mut waits = self.lock();

        if self.stopping.swap(true, Ordering::AcqRel) {
            return None;
        }

        let waiting = waits.waiting.take();
        Some(waiting.into_iter().map(|(_, waker)| waker))
    }

    pub fn next_callback(&self) -> Option<C> {
        self.lock()
            .callbacks
            .pop_first()
            .map(|(_, callback)| callback)
    }

    #[cfg(aktor_works)]
    pub fn has_callbacks(&self) -> bool {
        !self.lock().callbacks.is_empty()
    }

    fn lock(&self) -> parking_lot::MutexGuard<'_, Waits<C>> {
        lock(&self.waits)
    }
}

#[cfg(feature = "local")]
impl LocalStop {
    #[cfg(aktor_worker_server)]
    pub fn stop_worker(self: &Arc<Self>) {
        let Some(waiting) = self.flag.close() else {
            return;
        };

        WORKER.sync_scope(self.clone(), || {
            while let Some(callback) = self.flag.next_callback() {
                self.contain(callback);
            }
            wake_all(waiting, |payload| self.keep(payload));
        });
    }

    pub fn contain(&self, action: impl FnOnce()) {
        if let Err(payload) = crate::panic::catch(action) {
            self.keep(payload);
        }
    }

    fn keep(&self, payload: Payload) {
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

    fn caught(&self) -> parking_lot::MutexGuard<'_, Caught> {
        lock(&self.caught)
    }
}

impl<C> Future for StopWait<'_, C> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        this.flag.listen(&mut this.id, cx)
    }
}
impl<C> Drop for StopWait<'_, C> {
    fn drop(&mut self) {
        self.flag.forget(self.id);
    }
}

shows! {
    [] AktorStopping (stop => stopping: stop.is_stopping());
    [] AktorStopGuard;
    [C] StopFlag<C> (flag => stopping: flag.is_stopping());
}
