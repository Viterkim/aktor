use super::{AktorKillSwitch, AktorShutdownReport, Control};
use crate::{
    lock::{Mutex, lock},
    panic::Failure,
    waker,
};
use core::task::Waker;
use crossbeam_utils::CachePadded;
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

#[derive(Default)]
pub struct Callers {
    shards: [OnceLock<Option<Arc<Shard>>>; SHARDS],
}

type Shard = CachePadded<Mutex<Option<Slots>>>;

#[derive(Default)]
struct Slots {
    waiting: Vec<Option<Waker>>,
    free: Vec<usize>,
}

pub struct CallWait {
    // A task can move to another worker between registering and getting the answer.
    shard: Arc<Shard>,
    index: usize,
}
impl CallWait {
    fn poll_closed(&self, wake: &Waker) -> bool {
        {
            let locked = lock(&self.shard);
            let Some(slots) = locked.as_ref() else {
                return true;
            };
            if let Some(old) = &slots.waiting[self.index]
                && waker::same(old, wake)
            {
                return false;
            }
        }

        let wake = wake.clone();
        let mut locked = lock(&self.shard);
        let Some(slots) = locked.as_mut() else {
            return true;
        };
        let previous = slots.waiting[self.index].replace(wake);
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

            if self.index + 1 == slots.waiting.len() {
                slots.waiting.pop().flatten()
            } else {
                slots.free.push(self.index);
                slots.waiting[self.index].take()
            }
        };
        drop(previous);
    }
}

impl AktorKillSwitch {
    pub fn runner_closed(&self, wait: &mut Option<CallWait>, wake: &Waker) -> bool {
        // A watch subscriber can poll a call inside send_replace, before we drain the list.
        if self.is_stopping() && self.control.completed.borrow().is_some() {
            return true;
        }

        if let Some(wait) = wait {
            return wait.poll_closed(wake);
        }

        let entry = SHARD.with(|index| &self.control.callers.shards[*index]);
        let Some(shard) = entry.get_or_init(|| {
            let slots = Mutex::new(Some(Slots::default()));
            Some(Arc::new(CachePadded::new(slots)))
        }) else {
            return true;
        };

        let wake = wake.clone();
        let shard = shard.clone();
        let mut locked = lock(&shard);
        let Some(slots) = locked.as_mut() else {
            return true;
        };

        let index = match slots.free.pop() {
            Some(index) => {
                slots.waiting[index] = Some(wake);
                index
            }
            None => {
                slots.waiting.push(Some(wake));
                slots.waiting.len() - 1
            }
        };
        drop(locked);

        *wait = Some(CallWait { shard, index });
        false
    }
}

impl Control {
    pub fn publish_calls(&self, report: Arc<AktorShutdownReport>) {
        // A watch waker can panic before we've woken the calls on a stuck runner.
        let mut failure = None;
        Failure::catch(&mut failure, || {
            self.completed.send_replace(Some(report));
        });

        for entry in &self.callers.shards {
            // get() could miss a worker about to create its first list.
            let Some(shard) = entry.get_or_init(|| None) else {
                continue;
            };
            let slots = lock(shard).take();
            let Some(slots) = slots else {
                continue;
            };

            for wake in slots.waiting.into_iter().flatten() {
                Failure::catch(&mut failure, || wake.wake());
            }
        }

        if let Some(failure) = failure {
            failure.resume();
        }
    }
}
