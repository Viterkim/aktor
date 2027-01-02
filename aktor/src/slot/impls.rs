#[cfg(aktor_browser)]
pub mod browser;
#[cfg(any(aktor_dedicated, aktor_browser, feature = "embassy"))]
mod timed;
#[cfg(all(
    feature = "std",
    any(not(target_family = "wasm"), aktor_browser_threads)
))]
mod wait;

#[cfg(all(
    feature = "std",
    any(not(target_family = "wasm"), aktor_browser_threads)
))]
pub use wait::{aktor_sleep, aktor_sleep_until};

use super::*;
#[cfg(any(not(aktor_atomic_slots), aktor_works))]
use crate::lock;
#[cfg(not(aktor_browser_threads))]
use crate::waker::StoredWaker;
use crate::waker::{Payload, report_waker_panic};
#[cfg(target_has_atomic = "ptr")]
use alloc::task::Wake;
#[cfg(not(aktor_browser_threads))]
use core::future::poll_fn;
use core::task::Poll;
#[cfg(target_has_atomic = "ptr")]
use core::task::Waker;
#[cfg(any(aktor_browser, aktor_native_slots, feature = "embassy"))]
use core::time::Duration;
use portable_atomic::Ordering;

/// Pass on only the newest value, like a frame you haven't drawn yet. An unread value gets replaced.
pub fn aktor_latest<T>() -> (AktorLatestWriter<T>, AktorLatestReader<T>) {
    let shared = Arc::new(Shared {
        #[cfg(not(aktor_atomic_slots))]
        value: lock::new(Entry::new(None)),
        #[cfg(aktor_atomic_slots)]
        value: Exchange::default(),
        reader_gone: AtomicBool::new(false),
        writer_gone: AtomicBool::new(false),
        signal: Arc::default(),
    });
    let newest = AktorLatestReader {
        shared: shared.clone(),
    };

    (AktorLatestWriter { shared, bell: None }, newest)
}

pub fn aktor_latest_with<T>(bell: &AktorBell) -> (AktorLatestWriter<T>, AktorLatestReader<T>) {
    let (mut slot, newest) = aktor_latest();
    slot.bell = Some(bell.ringer());
    (slot, newest)
}

pub fn aktor_audio_settings<T>() -> (AktorLatestWriter<T>, AktorAudioSettings<T>) {
    let (writer, newest) = aktor_latest();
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

impl<T> AktorLatestWriter<T> {
    pub fn is_finished(&self) -> bool {
        self.shared.reader_gone.load(Ordering::Acquire)
    }

    /// Returns the unread value you replaced, or your own value if the reader is gone.
    pub fn send(&mut self, value: T) -> Option<T> {
        self.put(value)
    }

    fn put(&self, value: T) -> Option<T> {
        if self.is_finished() {
            return Some(value);
        }

        let previous = self.shared.write(Some(value));
        self.wake();
        previous
    }

    /// Update the unread value. The reader sees nothing while the closure runs.
    pub fn change<R>(&mut self, change: impl FnOnce(&mut Option<T>) -> R) -> R {
        #[cfg(aktor_works)]
        let _changing = Changing::new(&self.shared.signal);

        let mut value = self.shared.write(None);
        let result = change(&mut value);

        if let Some(value) = value {
            self.put(value);
        }

        result
    }

    fn wake(&self) {
        if let Some(bell) = &self.bell {
            bell.ring();
        }

        self.shared.signal.wake_reader(report_waker_panic);
    }
}
impl<T> Drop for AktorLatestWriter<T> {
    fn drop(&mut self) {
        self.shared.writer_gone.store(true, Ordering::Release);
        self.wake();
    }
}
impl<T> AktorLatestReader<T> {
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

    /// Wait for the next unread value. The loop
    /// `while let AktorWait::Ready(value) = newest.next().await` ends on stop or when
    /// the writer is gone and there's nothing left to read.
    pub async fn next(&mut self) -> AktorWait<T> {
        Bell::next(&self.shared.signal, || self.shared.read()).await
    }
}
impl<T> Drop for AktorLatestReader<T> {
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

        // Let the writer drop the old settings. Dropping them here
        // could lock the allocator in an audio callback.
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

    pub fn read(&self) -> Poll<AktorWait<T>> {
        // Check for close before reading so the reader can't miss the final send.
        let closed = self.writer_gone.load(Ordering::Acquire);
        match self.take() {
            Some(value) => Poll::Ready(AktorWait::Ready(value)),
            None if closed => Poll::Ready(AktorWait::WriterGone),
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

    /// Wait for the bell. Returns false when your thread or task is stopped.
    #[must_use = "false means the thread or task was asked to stop"]
    pub async fn next(&mut self) -> bool {
        Bell::next(&self.shared, || self.shared.read()).await.rang()
    }
}
impl AktorWait<()> {
    pub(crate) fn rang(self) -> bool {
        match self {
            Self::Ready(()) => true,
            Self::TimedOut | Self::Stopped | Self::WriterGone => false,
        }
    }
}
#[cfg(any(aktor_dedicated, aktor_browser, feature = "std", feature = "embassy"))]
impl From<AktorWait<()>> for AktorRang {
    fn from(wait: AktorWait<()>) -> Self {
        match wait {
            AktorWait::Ready(()) => Self::Yes,
            AktorWait::TimedOut => Self::TimedOut,
            AktorWait::Stopped | AktorWait::WriterGone => Self::Stopped,
        }
    }
}
#[cfg(any(aktor_browser, aktor_native_slots, feature = "embassy"))]
impl Until {
    pub fn after(duration: Duration) -> Self {
        #[cfg(any(aktor_browser, aktor_native_slots))]
        let deadline = AktorInstant::now().checked_add(duration);
        #[cfg(not(any(aktor_browser, aktor_native_slots)))]
        let deadline = (duration != Duration::MAX)
            .then(|| crate::timeout::embassy_deadline(AktorInstant::now(), duration));

        deadline.map_or(Self::Forever, Self::About)
    }

    pub fn deadline(self) -> Option<AktorInstant> {
        match self {
            Self::Forever => None,
            Self::About(deadline) | Self::Exactly(deadline) => Some(deadline),
        }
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
        // Without SeqCst the sender can miss `armed` while the reader misses `rang`.
        self.rang.swap(true, Ordering::SeqCst);
        #[cfg(not(aktor_browser))]
        if self.armed.load(Ordering::SeqCst) == DISARMED {
            return;
        }

        self.wake_reader(report_waker_panic);
    }

    pub fn read(&self) -> Poll<AktorWait<()>> {
        if self.rang.load(Ordering::SeqCst) && self.rang.swap(false, Ordering::Acquire) {
            Poll::Ready(AktorWait::Ready(()))
        } else {
            Poll::Pending
        }
    }

    fn wake_reader(&self, caught: impl FnOnce(Payload)) {
        #[cfg(aktor_browser_threads)]
        let _ = caught;

        #[cfg(aktor_browser)]
        self.pending.store(true, Ordering::Release);

        #[cfg(aktor_browser_threads)]
        self.sleeping.notify();

        #[cfg(not(aktor_browser_threads))]
        match self.armed.swap(DISARMED, Ordering::AcqRel) {
            TASK => self.waiter.take().wake(caught),
            #[cfg(aktor_native_slots)]
            THREAD => self.sleeping.unpark(),
            _ => {}
        }
    }

    pub async fn next<T>(
        bell: &Arc<Self>,
        mut read: impl FnMut() -> Poll<AktorWait<T>>,
    ) -> AktorWait<T> {
        #[cfg(not(aktor_works))]
        {
            bell.receive(&mut read).await
        }

        #[cfg(aktor_works)]
        {
            if let Some(next) = Work::unless_stopped(bell, bell.receive(&mut read)).await {
                return next;
            }
            if Work::current_is_cut() {
                return AktorWait::Stopped;
            }

            let mut on_stop = || bell.read_on_stop(&mut read);
            if let Poll::Ready(result) = bell.check(&mut on_stop) {
                return result;
            }

            Work::unless_cut(bell.receive(on_stop))
                .await
                .unwrap_or(AktorWait::Stopped)
        }
    }

    #[cfg(aktor_works)]
    pub fn read_on_stop<T>(
        &self,
        read: &mut impl FnMut() -> Poll<AktorWait<T>>,
    ) -> Poll<AktorWait<T>> {
        let before = self.changes.load(Ordering::Acquire);
        let result = read();
        let after = self.changes.load(Ordering::Acquire);

        match result {
            Poll::Pending if before == after && before.is_multiple_of(2) => {
                Poll::Ready(AktorWait::Stopped)
            }
            result => result,
        }
    }

    pub fn check<T>(&self, read: &mut impl FnMut() -> Poll<AktorWait<T>>) -> Poll<AktorWait<T>> {
        #[cfg(aktor_browser)]
        self.pending.store(false, Ordering::Relaxed);

        let result = read();
        #[cfg(aktor_browser)]
        if let Poll::Ready(AktorWait::Ready(_)) = &result {
            let reads = self.reads.load(Ordering::Relaxed);
            self.reads.store(reads.saturating_add(1), Ordering::Relaxed);
        }

        result
    }

    async fn receive<T>(&self, read: impl FnMut() -> Poll<AktorWait<T>>) -> AktorWait<T> {
        #[cfg(not(feature = "local"))]
        return self.wait_for_value(read).await;

        #[cfg(feature = "local")]
        {
            use crate::local::work;

            let mut next = core::pin::pin!(self.wait_for_value(read));
            let mut waited = false;

            core::future::poll_fn(|cx| {
                if !work::stopping(cx) {
                    waited = true;
                    return next.as_mut().poll(cx);
                }
                if let Some(cut) = work::poll_cut(cx, waited) {
                    return cut.map(|()| AktorWait::Stopped);
                }

                match next.as_mut().poll(cx) {
                    Poll::Ready(value) => Poll::Ready(value),
                    Poll::Pending => Poll::Ready(AktorWait::Stopped),
                }
            })
            .await
        }
    }

    async fn wait_for_value<T>(
        &self,
        mut read: impl FnMut() -> Poll<AktorWait<T>>,
    ) -> AktorWait<T> {
        #[cfg(aktor_browser)]
        {
            let reads = self.reads.load(Ordering::Relaxed);
            if reads >= 32 || (reads > 0 && self.pending.load(Ordering::Acquire)) {
                // Yield before reading so the browser can paint while the frame is in the slot.
                // Reset the count afterwards in case the caller cancels next() during the yield.
                browser::yield_now().await;
                self.reads.store(0, Ordering::Relaxed);
            }
        }

        let mut check = || self.check(&mut read);

        #[cfg(aktor_browser_threads)]
        loop {
            if let Poll::Ready(value) = check() {
                return value;
            }

            let armed = self.sleeping.arm();
            if let Poll::Ready(value) = check() {
                return value;
            }

            Work::needs_event_loop("A blocked worker can't wait with `next()`. Use `wait()`.");
            armed.next().await;
        }

        #[cfg(not(aktor_browser_threads))]
        {
            let _waiting = Waiting(self);
            poll_fn(|cx| {
                let value = check();
                if value.is_ready() {
                    return value;
                }
                match self.armed.load(Ordering::Relaxed) {
                    TASK => self.waiter.register(cx),
                    _ => drop(self.waiter.replace(StoredWaker::of(cx))),
                }

                // Register first so the sender sees the task or the reader sees the send.
                self.armed.swap(TASK, Ordering::SeqCst);
                check()
            })
            .await
        }
    }
}
#[cfg(aktor_works)]
impl StopBells {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);

        Self {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            registered: lock::new(Registrations {
                bells: Vec::new(),
                prune_at: 8,
            }),
        }
    }

    // Check for a stop after registering because `wake_all` may have run before registration.
    pub fn register(&self, bell: &Arc<Bell>) {
        let previous = bell.stops_with.load(Ordering::Relaxed);
        if previous == self.id {
            return;
        }

        let mut known = lock::lock(&self.registered);
        if known.bells.len() >= known.prune_at {
            known.bells.retain(|bell| bell.strong_count() > 0);
            known.prune_at = (known.bells.len() * 2).max(8);
            let room = known.prune_at;
            known.bells.shrink_to(room);
        }

        if previous == 0
            || !known
                .bells
                .iter()
                .any(|entry| entry.as_ptr() == Arc::as_ptr(bell))
        {
            known.bells.push(Arc::downgrade(bell));
        }
        bell.stops_with.store(self.id, Ordering::Relaxed);
    }

    pub fn wake_all(&self, caught: impl Fn(Payload)) {
        let bells = lock::lock(&self.registered).bells.clone();
        for bell in bells.iter().filter_map(Weak::upgrade) {
            bell.wake_reader(&caught);
        }
    }
}

#[cfg(aktor_works)]
impl<'a> Changing<'a> {
    fn new(bell: &'a Bell) -> Self {
        bell.changes.fetch_add(1, Ordering::AcqRel);
        Self(bell)
    }
}
#[cfg(aktor_works)]
impl Drop for Changing<'_> {
    fn drop(&mut self) {
        self.0.changes.fetch_add(1, Ordering::AcqRel);
        self.0.wake_reader(report_waker_panic);
    }
}
#[cfg(not(aktor_browser_threads))]
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let bell = self.0;
        if bell.armed.load(Ordering::Relaxed) != DISARMED
            && bell.armed.swap(DISARMED, Ordering::AcqRel) != DISARMED
        {
            drop(bell.waiter.take());
        }
    }
}

shows! {
    [T] AktorLatestWriter<T>;
    [T] AktorLatestReader<T>;
    [T] AktorAudioSettings<T>;
    [] AktorBell;
    [] AktorRinger;
    [] Bell;
}
#[cfg(aktor_works)]
shows! {
    [] StopBells;
}
