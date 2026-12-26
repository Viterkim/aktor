use super::AktorInstant;
use crossbeam_utils::atomic::AtomicCell;
#[cfg(windows)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    cell::OnceCell,
    mem,
    sync::Arc,
    thread::{self, Thread},
};

#[derive(Default)]
pub struct Sleeper {
    parked: AtomicCell<Option<Arc<Parker>>>,
    threads: AtomicCell<Option<Box<Threads>>>,
}

/// Windows can only wake a parked thread on its 15 ms tick, so our own threads sleep on an alarm there.
#[derive(Debug)]
pub struct Parker {
    thread: Thread,
    #[cfg(windows)]
    alarm: Option<aktor_alarm::Alarm>,
    #[cfg(windows)]
    told: AtomicBool,
}

struct Threads {
    current: Arc<Parker>,
    previous: Vec<Arc<Parker>>,
}

pub struct Armed<'a> {
    sleeper: &'a Sleeper,
    parker: Arc<Parker>,
}

const _: () = assert!(AtomicCell::<Option<Arc<Parker>>>::is_lock_free());
const _: () = assert!(AtomicCell::<Option<Box<Threads>>>::is_lock_free());

thread_local! {
    static PARKER: OnceCell<Arc<Parker>> = const { OnceCell::new() };
}

impl Parker {
    fn new() -> Self {
        Self {
            thread: thread::current(),
            #[cfg(windows)]
            alarm: None,
            #[cfg(windows)]
            told: AtomicBool::new(false),
        }
    }

    /// Call this before anything of the user runs on the thread, the first wait there decides which parker it keeps.
    #[cfg(aktor_dedicated)]
    pub fn prepare() -> std::io::Result<()> {
        #[cfg(windows)]
        {
            let parker = Arc::new(Self {
                alarm: aktor_alarm::Alarm::new()?,
                ..Self::new()
            });
            PARKER.with(|own| drop(own.set(parker)));
        }
        Ok(())
    }

    pub fn current() -> Arc<Self> {
        // A thread local's destructor can still wait after PARKER is gone.
        PARKER
            .try_with(|own| own.get_or_init(|| Arc::new(Self::new())).clone())
            .unwrap_or_else(|_| Arc::new(Self::new()))
    }

    pub fn unpark(&self) {
        #[cfg(windows)]
        if self.alarm.as_ref().is_some_and(aktor_alarm::Alarm::ring) {
            return;
        }

        self.thread.unpark();
    }

    pub fn park(&self, until: Option<AktorInstant>) {
        #[cfg(windows)]
        if self.waits_on_alarm(until.map_or(aktor_alarm::Until::Rung, aktor_alarm::Until::About)) {
            return;
        }

        match until {
            Some(until) => {
                thread::park_timeout(until.saturating_duration_since(AktorInstant::now()));
            }
            None => thread::park(),
        }
    }

    #[cfg(windows)]
    fn park_exactly(&self, until: AktorInstant) {
        if !self.waits_on_alarm(aktor_alarm::Until::Exactly(until)) {
            thread::park_timeout(until.saturating_duration_since(AktorInstant::now()));
        }
    }

    #[cfg(windows)]
    fn waits_on_alarm(&self, until: aktor_alarm::Until) -> bool {
        let Some(alarm) = &self.alarm else {
            return false;
        };
        let Err(error) = alarm.wait(until) else {
            return true;
        };

        // A ring from just before can be lost with the alarm, so the first time we go and look again.
        let first = !self.told.swap(true, Ordering::Relaxed);
        if first {
            eprintln!("Aktor: Windows' timer broke, waits here can be 15 ms late now: {error}");
        }
        first
    }

    #[cfg(all(windows, aktor_dedicated))]
    pub fn has_alarm(&self) -> bool {
        self.alarm.is_some()
    }
}

impl Sleeper {
    pub fn unpark(&self) {
        if let Some(parker) = self.parked.take() {
            parker.unpark();
        }
    }

    pub fn arm(&self) -> Armed<'_> {
        let current = Parker::current();
        let mut threads = match self.threads.take() {
            Some(threads) => threads,
            None => Box::new(Threads {
                current: current.clone(),
                previous: Vec::new(),
            }),
        };

        // A timeout can let the reader move to another thread while the sound
        // callback is still in unpark(). Keep the last reference on this side.
        threads
            .previous
            .retain(|old| Arc::strong_count(old) > 1 && !Arc::ptr_eq(old, &current));
        if !Arc::ptr_eq(&threads.current, &current) {
            let old = mem::replace(&mut threads.current, current.clone());
            if Arc::strong_count(&old) > 1 {
                threads.previous.push(old);
            }
        }
        self.threads.store(Some(threads));

        // Always swap, also when nobody took the old one. It pairs with the `take()` of the sender.
        drop(self.parked.swap(Some(current.clone())));
        Armed {
            sleeper: self,
            parker: current,
        }
    }
}
impl Armed<'_> {
    pub fn wait(self, until: Option<AktorInstant>) {
        self.parker.park(until);
    }

    #[cfg(windows)]
    pub fn wait_exactly(self, until: AktorInstant) {
        self.parker.park_exactly(until);
    }
}
impl Drop for Armed<'_> {
    fn drop(&mut self) {
        self.sleeper.parked.take();
    }
}
