#[cfg(aktor_browser)]
pub mod browser;
#[cfg(any(aktor_dedicated, aktor_browser, feature = "embassy"))]
mod timed;
#[cfg(all(
    feature = "std",
    any(not(target_family = "wasm"), aktor_browser_threads)
))]
mod wait;

use super::*;
#[cfg(not(aktor_atomic_slots))]
use crate::lock;
#[cfg(aktor_browser_threads)]
use crate::threads::current_stop;
#[cfg(target_has_atomic = "ptr")]
use alloc::task::Wake;
#[cfg(not(aktor_browser_threads))]
use core::future::poll_fn;
use core::task::Poll;
#[cfg(target_has_atomic = "ptr")]
use core::task::Waker;
use portable_atomic::Ordering;

pub fn aktor_slot<T>() -> (AktorSlot<T>, AktorNewest<T>) {
    let shared = Arc::new(Shared {
        #[cfg(not(aktor_atomic_slots))]
        value: lock::new(Entry::new(None)),
        #[cfg(aktor_atomic_slots)]
        value: Exchange::default(),
        reader_gone: AtomicBool::new(false),
        writer_gone: AtomicBool::new(false),
        signal: Signal::default(),
    });
    let newest = AktorNewest {
        shared: shared.clone(),
    };

    (AktorSlot { shared, bell: None }, newest)
}

pub fn aktor_slot_with<T>(bell: &AktorBell) -> (AktorSlot<T>, AktorNewest<T>) {
    let (mut slot, newest) = aktor_slot();
    slot.bell = Some(bell.ringer());
    (slot, newest)
}

pub fn aktor_audio_settings<T>() -> (AktorSlot<T>, AktorAudioSettings<T>) {
    let (writer, newest) = aktor_slot();
    let settings = AktorAudioSettings {
        newest,
        current: None,
    };

    (writer, settings)
}
impl<T> AktorAudioSettings<T> {
    pub fn borrow(&mut self) -> Option<&T> {
        self.newest.shared.update(&mut self.current);
        self.current.as_ref()
    }
}

impl<T> AktorSlot<T> {
    pub fn is_finished(&self) -> bool {
        self.shared.reader_gone.load(Ordering::Acquire)
    }

    pub fn send(&mut self, value: T) -> Option<T> {
        if self.is_finished() {
            return Some(value);
        }

        let previous = self.shared.write(Some(value));
        self.wake();
        previous
    }

    pub fn change<R>(&mut self, change: impl FnOnce(&mut Option<T>) -> R) -> R {
        // There's only one writer, so we can let the reader carry on while we work.
        let mut value = self.shared.write(None);
        let result = change(&mut value);

        if let Some(value) = value {
            self.send(value);
        }

        result
    }

    fn wake(&self) {
        if let Some(bell) = &self.bell {
            bell.ring();
        }

        self.shared.signal.wake();
    }
}
impl<T> Drop for AktorSlot<T> {
    fn drop(&mut self) {
        self.shared.writer_gone.store(true, Ordering::Release);
        self.wake();
    }
}
impl<T> AktorNewest<T> {
    pub fn take(&mut self) -> Option<T> {
        self.shared.take()
    }

    pub fn is_finished(&mut self) -> bool {
        if !self.shared.writer_gone.load(Ordering::Acquire) {
            return false;
        }

        #[cfg(aktor_atomic_slots)]
        {
            self.shared.value.empty_after_close()
        }
        #[cfg(not(aktor_atomic_slots))]
        {
            lock::with(&self.shared.value, |entry| !entry.unread)
        }
    }

    pub async fn next(&mut self) -> Option<T> {
        self.shared.signal.next(|| self.shared.read()).await
    }
}
impl<T> Drop for AktorNewest<T> {
    fn drop(&mut self) {
        self.shared.reader_gone.store(true, Ordering::Release);
        #[cfg(aktor_atomic_slots)]
        self.shared.value.close_reader();
        #[cfg(not(aktor_atomic_slots))]
        drop(self.take());
    }
}
impl<T> Entry<T> {
    pub fn new(value: Option<T>) -> Self {
        Self {
            unread: value.is_some(),
            value,
        }
    }

    pub fn update(&mut self, current: &mut Option<T>) {
        if !self.unread {
            return;
        }

        // Send the old settings back to the writer. Dropping them here
        // could take the allocator lock in an audio callback.
        core::mem::swap(&mut self.value, current);
        self.unread = false;
    }

    pub fn previous(self) -> Option<T> {
        if self.unread { self.value } else { None }
    }
}
impl<T> Shared<T> {
    fn write(&self, value: Option<T>) -> Option<T> {
        #[cfg(aktor_atomic_slots)]
        {
            self.value.write(value)
        }
        #[cfg(not(aktor_atomic_slots))]
        {
            let old = lock::with(&self.value, |old| {
                let entry = Entry::new(value);
                if self.reader_gone.load(Ordering::Acquire) {
                    return entry;
                }

                core::mem::replace(old, entry)
            });
            old.previous()
        }
    }

    fn update(&self, current: &mut Option<T>) {
        #[cfg(aktor_atomic_slots)]
        self.value.update(current);

        #[cfg(not(aktor_atomic_slots))]
        lock::with(&self.value, |entry| entry.update(current));
    }

    fn take(&self) -> Option<T> {
        let mut value = None;
        self.update(&mut value);
        value
    }

    pub fn read(&self) -> Poll<Option<T>> {
        // After we see the close we still owe the reader the last send.
        let closed = self.writer_gone.load(Ordering::Acquire);
        match self.take() {
            Some(value) => Poll::Ready(Some(value)),
            None if closed => Poll::Ready(None),
            None => Poll::Pending,
        }
    }
}
impl AktorBell {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ringer(&self) -> AktorRinger {
        AktorRinger {
            shared: self.shared.clone(),
        }
    }

    #[must_use = "use `while bell.next().await` so the loop ends when the thread stops"]
    pub async fn next(&mut self) -> bool {
        self.shared
            .signal
            .next(|| self.shared.read())
            .await
            .is_some()
    }
}
impl AktorRinger {
    pub fn ring(&self) {
        self.shared.ring();
    }
}
#[cfg(target_has_atomic = "ptr")]
impl From<AktorRinger> for Waker {
    fn from(ringer: AktorRinger) -> Self {
        Self::from(ringer.shared)
    }
}
#[cfg(target_has_atomic = "ptr")]
impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.ring();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ring();
    }
}
impl Bell {
    fn ring(&self) {
        self.rang.swap(true, Ordering::AcqRel);
        self.signal.wake();
    }

    pub fn read(&self) -> Poll<Option<()>> {
        if self.rang.swap(false, Ordering::Acquire) {
            Poll::Ready(Some(()))
        } else {
            Poll::Pending
        }
    }
}
impl Signal {
    fn wake(&self) {
        #[cfg(aktor_browser)]
        self.pending.store(true, Ordering::Release);

        #[cfg(aktor_browser_threads)]
        self.sleeping.notify();

        #[cfg(aktor_native_slots)]
        if self.sleeping.unpark() {
            return;
        }

        #[cfg(not(aktor_browser_threads))]
        if self.task_armed.swap(false, Ordering::AcqRel)
            && let Some(waker) = self.waiter.take()
        {
            waker.wake();
        }
    }

    pub async fn next<T>(&self, read: impl FnMut() -> Poll<Option<T>>) -> Option<T> {
        let next = self.receive(read);

        #[cfg(aktor_browser_threads)]
        if let Some(stop) = current_stop() {
            return tokio::select! {
                biased;
                _ = stop.stopped() => None,
                value = next => value,
            };
        }

        next.await
    }

    pub fn check<T>(&self, read: &mut impl FnMut() -> Poll<Option<T>>) -> Poll<Option<T>> {
        #[cfg(aktor_browser)]
        self.pending.store(false, Ordering::Relaxed);

        let result = read();
        #[cfg(aktor_browser)]
        if let Poll::Ready(Some(_)) = &result {
            let reads = self.reads.load(Ordering::Relaxed);
            self.reads.store(reads.saturating_add(1), Ordering::Relaxed);
        }

        result
    }

    async fn receive<T>(&self, mut read: impl FnMut() -> Poll<Option<T>>) -> Option<T> {
        #[cfg(aktor_browser)]
        {
            let reads = self.reads.load(Ordering::Relaxed);
            if reads >= 32 || (reads > 0 && self.pending.load(Ordering::Acquire)) {
                // Leave the frame in the slot while the browser paints. A cancelled
                // next() may never finish yielding, so reset the count afterwards.
                browser::yield_now().await;
                self.reads.store(0, Ordering::Relaxed);
            }
        }

        let mut check = || self.check(&mut read);
        if let Poll::Ready(value) = check() {
            return value;
        }

        #[cfg(aktor_browser_threads)]
        loop {
            let armed = self.sleeping.arm();
            if let Poll::Ready(value) = check() {
                return value;
            }

            armed.next().await;
        }

        #[cfg(not(aktor_browser_threads))]
        {
            let _waiting = Waiting(self);
            poll_fn(|cx| {
                if let Some(replacement) = self.waiter.replacement(cx) {
                    self.waiter.replace(replacement);
                }

                // Either the sender sees the task or the final check sees the send.
                self.task_armed.swap(true, Ordering::AcqRel);
                check()
            })
            .await
        }
    }
}
#[cfg(not(aktor_browser_threads))]
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.task_armed.store(false, Ordering::Release);
        self.0.waiter.take();
    }
}
