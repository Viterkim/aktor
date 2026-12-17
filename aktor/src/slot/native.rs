use crossbeam_utils::atomic::AtomicCell;
use std::{
    mem,
    sync::Arc,
    thread::{self, Thread},
    time::Duration,
};

#[derive(Default)]
pub struct Sleeper {
    parked: AtomicCell<Option<Arc<Thread>>>,
    threads: AtomicCell<Option<Box<Threads>>>,
}

struct Threads {
    current: Arc<Thread>,
    previous: Vec<Arc<Thread>>,
}

pub struct Armed<'a>(&'a Sleeper);

const _: () = assert!(AtomicCell::<Option<Arc<Thread>>>::is_lock_free());
const _: () = assert!(AtomicCell::<Option<Box<Threads>>>::is_lock_free());

impl Sleeper {
    pub fn unpark(&self) -> bool {
        let Some(thread) = self.parked.take() else {
            return false;
        };

        thread.unpark();
        true
    }

    pub fn arm(&self) -> Armed<'_> {
        let current = thread::current();
        let mut threads = match self.threads.take() {
            Some(threads) => threads,
            None => Box::new(Threads {
                current: Arc::new(current.clone()),
                previous: Vec::new(),
            }),
        };

        // A timeout can let the reader move to another thread while the sound
        // callback is still in unpark(). Keep the last reference on this side.
        threads.previous.retain(|old| Arc::strong_count(old) > 1);
        if threads.current.id() != current.id() {
            let old = mem::replace(&mut threads.current, Arc::new(current));
            if Arc::strong_count(&old) > 1 {
                threads.previous.push(old);
            }
        }

        let target = threads.current.clone();
        self.threads.store(Some(threads));

        // Pair with take() even when the sender found nobody to unpark.
        drop(self.parked.swap(Some(target)));
        Armed(self)
    }
}
impl Armed<'_> {
    pub fn wait(self, timeout: Option<Duration>) {
        match timeout {
            Some(duration) => thread::park_timeout(duration),
            None => thread::park(),
        }
    }
}
impl Drop for Armed<'_> {
    fn drop(&mut self) {
        self.0.parked.take();
    }
}
