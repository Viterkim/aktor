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

// On Windows a `park_timeout` can be 15 ms late, so aktor threads use an alarm.
#[derive(Debug)]
pub struct Parker {
    thread: Thread,
    #[cfg(windows)]
    alarm: Option<aktor_alarm::Alarm>,
    #[cfg(windows)]
    alarm_error_reported: AtomicBool,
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
            alarm_error_reported: AtomicBool::new(false),
        }
    }

    // The first wait sets the thread's parker permanently. Install the alarm before running user code.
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

    pub fn park(&self, deadline: Option<AktorInstant>) {
        #[cfg(windows)]
        if self.wait_on_alarm(deadline.map_or(aktor_alarm::Until::Rung, aktor_alarm::Until::About))
        {
            return;
        }

        match deadline {
            Some(deadline) => {
                thread::park_timeout(deadline.saturating_duration_since(AktorInstant::now()));
            }
            None => thread::park(),
        }
    }

    #[cfg(windows)]
    fn park_exactly(&self, deadline: AktorInstant) {
        if !self.wait_on_alarm(aktor_alarm::Until::Exactly(deadline)) {
            thread::park_timeout(deadline.saturating_duration_since(AktorInstant::now()));
        }
    }

    #[cfg(windows)]
    fn wait_on_alarm(&self, deadline: aktor_alarm::Until) -> bool {
        let Some(alarm) = &self.alarm else {
            return false;
        };
        let Err(error) = alarm.wait(deadline) else {
            return true;
        };

        let first = !self.alarm_error_reported.swap(true, Ordering::Relaxed);
        if first {
            eprintln!("Aktor: Windows timer failed ({error}). This thread may wake 15 ms late.");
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

        // After a timeout the reader can switch threads during `unpark()`.
        // Keep a reference here so the audio callback doesn't have to free the old parker.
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

        // Swap even with the same parker. This pairs with the sender's `take()`.
        drop(self.parked.swap(Some(current.clone())));
        Armed {
            sleeper: self,
            parker: current,
        }
    }
}
impl Armed<'_> {
    pub fn wait(self, deadline: Option<AktorInstant>) {
        self.parker.park(deadline);
    }

    #[cfg(windows)]
    pub fn wait_exactly(self, deadline: AktorInstant) {
        self.parker.park_exactly(deadline);
    }
}
impl Drop for Armed<'_> {
    fn drop(&mut self) {
        self.sleeper.parked.take();
    }
}
