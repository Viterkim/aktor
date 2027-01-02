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
    #[cfg(feature = "local")]
    pub(crate) fn local(stop: Arc<LocalStop>) -> Self {
        Self(Stop::Local(stop))
    }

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

    /// Register a callback to interrupt a blocking wait. Dropping the guard before a stop unregisters the callback.
    /// Once a stop is requested, dropping the guard has no effect and new callbacks run immediately.
    /// Normally `end` waits for the callback up to the shutdown deadline. On a `CantStop` thread
    /// `end` and the callback can run at the same time.
    ///
    /// Panics in a browser worker running `aktor_thread` or a regular function passed to
    /// `aktor_task`. A blocked worker can't run callbacks. Bells and `aktor_latest` wake on stop.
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
            "A browser worker running `aktor_thread` or a regular `aktor_task` function can't run `on_stop` callbacks. Wait on a bell or `aktor_latest`, or pass an async function to `aktor_task`."
        );
    }

    #[cfg(all(target_family = "wasm", not(feature = "bevy")))]
    let callback = crate::kept::local_callback(callback);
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
impl Drop for LocalContextGuard {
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
            listeners: crate::lock::new(Listeners {
                wakers: Few::default(),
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

    pub fn listen(&self, id: &mut Option<usize>, cx: &Context<'_>) -> Poll<()> {
        if self.is_stopping() {
            return Poll::Ready(());
        }

        let waker = StoredWaker::of(cx);
        let replaced = {
            let mut listeners = self.lock();

            if self.is_stopping() {
                return Poll::Ready(());
            }

            let slot =
                id.and_then(|id| listeners.wakers.iter_mut().find(|(entry, _)| *entry == id));
            match slot {
                Some((_, slot)) => Some(core::mem::replace(slot, waker)),
                None => {
                    let next = listeners.next;
                    listeners.next += 1;
                    listeners.wakers.push((next, waker));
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

        let removed = self.lock().wakers.remove(|(entry, _)| *entry == id);

        drop(removed);
    }

    #[cfg(aktor_works)]
    pub fn raise(&self, caught: impl FnMut(Payload)) -> bool {
        let Some(wakers) = self.close() else {
            return false;
        };

        wake_all(wakers, caught);
        true
    }

    pub fn on_stop(&self, callback: C) -> Result<usize, C> {
        let mut listeners = self.lock();

        if self.is_stopping() {
            return Err(callback);
        }

        let id = listeners.next;
        listeners.next += 1;
        listeners.callbacks.insert(id, callback);
        Ok(id)
    }

    pub fn unregister(&self, id: usize) -> Option<C> {
        let mut listeners = self.lock();
        if self.is_stopping() {
            return None;
        }

        listeners.callbacks.remove(&id)
    }

    pub fn close(&self) -> Option<impl Iterator<Item = StoredWaker> + use<C>> {
        if self.is_stopping() {
            return None;
        }

        let mut listeners = self.lock();

        if self.stopping.swap(true, Ordering::AcqRel) {
            return None;
        }

        let wakers = listeners.wakers.take();
        Some(wakers.into_iter().map(|(_, waker)| waker))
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

    fn lock(&self) -> parking_lot::MutexGuard<'_, Listeners<C>> {
        lock(&self.listeners)
    }
}

#[cfg(feature = "local")]
impl LocalStop {
    #[cfg(aktor_worker_server)]
    pub fn stop_worker(self: &Arc<Self>) {
        let Some(wakers) = self.flag.close() else {
            return;
        };

        WORKER.sync_scope(self.clone(), || {
            while let Some(callback) = self.flag.next_callback() {
                self.contain(callback);
            }
            wake_all(wakers, |payload| self.record_panic(payload));
        });
    }

    pub fn contain(&self, action: impl FnOnce()) {
        if let Err(payload) = crate::panic::catch(action) {
            self.record_panic(payload);
        }
    }

    fn record_panic(&self, payload: Payload) {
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
