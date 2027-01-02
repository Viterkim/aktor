use super::*;
use crate::lock::lock;
use portable_atomic::{AtomicU64, Ordering};
use std::{sync::OnceLock, thread::ThreadId};

#[derive(Clone, Debug)]
pub struct AktorTaskTiming {
    pub name: String,
    pub queued: Instant,
    pub first_poll: Option<Instant>,
    pub last_poll: Option<Instant>,
    pub polling: bool,
    pub worker: Option<ThreadId>,
    pub stop: Option<Instant>,
    pub finished: Option<Instant>,
}

pub struct Timing {
    queued: Instant,
    first: OnceLock<Instant>,
    worker: Mutex<Option<ThreadId>>,
    slow: AtomicBool,
    last: AtomicU64,
    pub finished: OnceLock<Instant>,
}

const POLLING: u64 = 1 << 63;

impl Work {
    pub fn queued(&self) {
        self.timing.get_or_init(|| {
            Box::new(Timing {
                queued: Instant::now(),
                first: OnceLock::new(),
                worker: Default::default(),
                slow: AtomicBool::new(false),
                last: AtomicU64::default(),
                finished: OnceLock::new(),
            })
        });
    }

    pub fn leave_worker(&self) {
        if self.is_settled() {
            return;
        }

        if self.timing.get().is_some()
            && let Some(app) = self.app.as_ref().and_then(WeakKill::upgrade)
        {
            app.abandon_worker(self.id);
        }
    }

    pub fn slow_poll(&self, slow: bool) {
        if let Some(timing) = self.timing.get() {
            timing.slow.store(slow, Ordering::Relaxed);
        }
    }

    pub fn slow(&self) -> bool {
        self.timing
            .get()
            .is_some_and(|timing| timing.slow.load(Ordering::Relaxed))
    }

    pub fn task_poll<R>(&self, now: Instant, poll: impl FnOnce() -> R) -> R {
        let Some(timing) = self.timing.get() else {
            return poll();
        };

        timing.first.get_or_init(|| now);
        *lock(&timing.worker) = Some(current_thread_id());
        let elapsed = now.duration_since(timing.queued).as_nanos() as u64;
        timing.last.store(elapsed | POLLING, Ordering::Release);
        struct Polling<'a>(&'a AtomicU64, u64);
        impl Drop for Polling<'_> {
            fn drop(&mut self) {
                self.0.store(self.1, Ordering::Release);
            }
        }
        let _polling = Polling(&timing.last, elapsed);
        poll()
    }

    pub fn task_timing(&self) -> Option<AktorTaskTiming> {
        let timing = self.timing.get()?;
        let finished = timing.finished.get().copied();
        let last = timing.last.load(Ordering::Acquire);
        let first = timing.first.get();

        Some(AktorTaskTiming {
            name: self.name.clone(),
            queued: timing.queued,
            first_poll: first.copied(),
            last_poll: first
                .map(|_| timing.queued + std::time::Duration::from_nanos(last & !POLLING)),
            polling: last & POLLING != 0,
            worker: *lock(&timing.worker),
            stop: lock(&self.times).map(|times| times.requested_at),
            finished,
        })
    }
}
