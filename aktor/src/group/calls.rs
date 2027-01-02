use super::{AktorKillSwitch, CloseRecord, Control};
use crate::{
    few::Few,
    lock::{Mutex, lock},
    waker::{StoredWaker, wake_all},
};
use core::task::Waker;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicUsize, Ordering},
};

const SHARDS: usize = 16;

std::thread_local! {
    static SHARD: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS
    };
}

const CLOSED: usize = 1 << SHARDS;

#[derive(Default)]
pub struct Callers {
    used: AtomicUsize,
    shards: [OnceLock<Option<Arc<Shard>>>; SHARDS],
}
impl Callers {
    // Shutdown only drains used shards. A late `fetch_or` must see CLOSED.
    fn shard(&self, index: usize) -> Option<&Arc<Shard>> {
        let bit = 1 << index;
        let mut used = self.used.load(Ordering::Acquire);

        if used & bit == 0 {
            used = self.used.fetch_or(bit, Ordering::AcqRel);
        }
        if used & CLOSED != 0 {
            return None;
        }

        let shard = self.shards[index].get_or_init(|| {
            let slots = Mutex::new(Some(Slots::default()));
            Some(Arc::new(slots))
        });
        shard.as_ref()
    }
}

type Shard = Mutex<Option<Slots>>;

#[derive(Default)]
struct Slots {
    waiting: Few<StoredWaker>,
    free: Vec<usize>,
    callers: usize,
}
impl Slots {
    fn enter(&mut self, wake: StoredWaker) -> usize {
        self.callers += 1;

        if let Some(index) = self.free.pop()
            && let Some(slot) = self.waiting.get_mut(index)
        {
            *slot = wake;
            return index;
        }

        self.waiting.push(wake)
    }

    fn leave(&mut self, index: usize) -> StoredWaker {
        let waker = self
            .waiting
            .get_mut(index)
            .map(StoredWaker::take)
            .unwrap_or_default();
        self.callers -= 1;

        match self.callers {
            0 => *self = Self::default(),
            _ => self.free.push(index),
        }
        waker
    }
}

pub struct CallWait {
    shard: Arc<Shard>,
    index: usize,
}
impl CallWait {
    fn poll_closed(&self, wake: &Waker) -> bool {
        {
            let mut locked = lock(&self.shard);
            let Some(slots) = locked.as_mut() else {
                return true;
            };
            if slots
                .waiting
                .get_mut(self.index)
                .is_some_and(|waker| waker.is(wake))
            {
                return false;
            }
        }

        let wake = StoredWaker::from(wake.clone());
        let mut locked = lock(&self.shard);
        let Some(slots) = locked.as_mut() else {
            return true;
        };
        let previous = slots
            .waiting
            .get_mut(self.index)
            .map(|waker| waker.replace(wake));
        drop(locked);
        drop(previous);
        false
    }
}
impl Drop for CallWait {
    fn drop(&mut self) {
        let previous = {
            let mut locked = lock(&self.shard);
            let Some(slots) = locked.as_mut() else {
                return;
            };

            slots.leave(self.index)
        };
        drop(previous);
    }
}

impl AktorKillSwitch {
    pub fn runner_closed(&self, wait: &mut Option<CallWait>, wake: &Waker) -> bool {
        // Publishing `completed` can wake a task that polls this call before we drain the shards.
        if self.is_stopping() && self.is_closed() {
            return true;
        }

        if let Some(wait) = wait {
            return wait.poll_closed(wake);
        }

        let Some(shard) = SHARD.with(|index| self.control.callers.shard(*index)) else {
            return true;
        };

        let wake = StoredWaker::from(wake.clone());
        let shard = shard.clone();
        let mut locked = lock(&shard);
        let Some(slots) = locked.as_mut() else {
            return true;
        };

        let index = slots.enter(wake);
        drop(locked);

        *wait = Some(CallWait { shard, index });
        false
    }
}

impl Control {
    pub fn publish_calls(&self, report: Arc<CloseRecord>) {
        self.signals
            .completed
            .send_catching(Some(report), |payload| self.caught(payload));

        let used = self.callers.used.fetch_or(CLOSED, Ordering::AcqRel);
        for (index, entry) in self.callers.shards.iter().enumerate() {
            if used & (1 << index) == 0 {
                continue;
            }

            // `get()` could miss a worker that marked the shard as used but hasn't initialized the wait list yet.
            let Some(shard) = entry.get_or_init(|| None) else {
                continue;
            };
            let slots = lock(shard).take();
            let Some(slots) = slots else {
                continue;
            };

            wake_all(slots.waiting, |payload| self.caught(payload));
        }
    }
}

shows! {
    [] CallWait;
}
