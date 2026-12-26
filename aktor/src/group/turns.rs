#[cfg(aktor_works)]
use super::shutdown::Timer;
use super::{Arc, AtomicBool, Duration, Instant, Ordering};
use crate::{
    lock::{Mutex, lock},
    waker::Theirs,
};
use core::{
    sync::atomic::AtomicU8,
    task::{Context, Poll, Waker},
};
use std::{sync::Weak, task::Wake};

/// How long somebody couldn't go on because its thread was busy, that doesn't count when we look if it hangs.
///
/// A blocked tokio thread doesn't get to its timers and sockets either, so nobody wakes us there. That's why it ticks
/// by itself while somebody asks, and a late tick means the thread was busy.
#[derive(Default)]
pub struct Turns {
    counts: AtomicBool,
    polling: AtomicBool,
    woken: AtomicBool,
    asking: AtomicU8,
    step: Duration,
    waits: Mutex<Waits>,
    waker: Mutex<Weak<Woke>>,
}

shows! { [] Turns; [] Poke; }

#[derive(Default)]
struct Waits {
    woken_at: Option<Instant>,
    last_seen: Option<Instant>,
    tick: Option<Instant>,
    lost: Duration,
}

#[derive(Clone, Copy, Debug)]
pub enum Asks {
    PushesPileUp = 1,
    Closing = 2,
}

impl Turns {
    pub fn new(grace: Duration) -> Self {
        Self {
            step: (grace / 16).min(Duration::from_millis(10)),
            ..Self::default()
        }
    }

    pub fn starts(&self) {
        self.counts.store(true, Ordering::Release);
        self.woke();
    }

    pub fn counts(&self) -> bool {
        self.counts.load(Ordering::Acquire)
    }

    pub fn is_polling(&self) -> bool {
        self.polling.load(Ordering::Acquire)
    }

    /// Wake the `Poke` you get so it starts to tick, but never while you hold a lock.
    #[must_use]
    pub fn ask(&self, why: Asks, now: Instant) -> Option<Poke> {
        if self.asks(why) {
            return None;
        }

        {
            let mut waits = lock(&self.waits);
            if self.asking.fetch_or(why as u8, Ordering::AcqRel) != 0 {
                return None;
            }
            waits.last_seen = Some(now);
            waits.woken_at = None;
            waits.tick = None;
        }
        lock(&self.waker).upgrade().map(Poke)
    }

    pub fn asks(&self, why: Asks) -> bool {
        self.asking.load(Ordering::Relaxed) & why as u8 != 0
    }

    pub fn stop_asking(&self, why: Asks) {
        self.asking.fetch_and(!(why as u8), Ordering::AcqRel);
    }

    pub fn lost(&self, now: Instant) -> Duration {
        let mut waits = lock(&self.waits);
        if !self.counts() || self.is_polling() {
            return waits.lost;
        }

        let ready = match self.woken.load(Ordering::Acquire) {
            true => *waits.woken_at.get_or_insert(now),
            false => now,
        };
        waits
            .lost
            .saturating_add(self.not_its_own(&waits, ready, now))
    }

    fn not_its_own(&self, waits: &Waits, ready: Instant, now: Instant) -> Duration {
        const SLACK: Duration = Duration::from_millis(3);

        let due = waits
            .last_seen
            .map(|seen| seen.max(waits.tick.unwrap_or(seen + self.step)));
        let late = due.map_or(Duration::ZERO, |due| ready.saturating_duration_since(due));

        late.saturating_sub(SLACK)
            .saturating_add(now.saturating_duration_since(ready))
    }

    fn is_asked(&self) -> bool {
        self.asking.load(Ordering::Relaxed) != 0
    }

    fn woke(&self) {
        self.woken.store(true, Ordering::Release);

        if self.is_asked() {
            self.waits_from_now();
        }
    }

    #[cold]
    fn waits_from_now(&self) {
        // A browser's audio thread can wake us and the clock can trap there, so read the clock before the lock.
        let now = Instant::now();
        let mut waits = lock(&self.waits);

        if !self.is_polling() && self.woken.load(Ordering::Acquire) {
            waits.woken_at.get_or_insert(now);
        }
    }

    fn begins(&self) {
        if self.is_asked() {
            self.has_its_turn();
        } else if self.woken.load(Ordering::Relaxed) {
            self.woken.store(false, Ordering::Relaxed);
        }

        self.polling.store(true, Ordering::Release);
    }

    #[cold]
    fn has_its_turn(&self) {
        let now = Instant::now();
        let mut waits = lock(&self.waits);
        let woken = self.woken.swap(false, Ordering::AcqRel);
        let woken_at = waits.woken_at.take().filter(|_| woken);

        let lost = self.not_its_own(&waits, woken_at.unwrap_or(now), now);
        waits.lost += lost;
        waits.last_seen = Some(now);
    }

    pub fn ends(&self, still_blocks: bool) {
        if self.is_asked() {
            self.gave_its_turn_back();
        }

        self.polling.store(still_blocks, Ordering::Release);
    }

    #[cold]
    fn gave_its_turn_back(&self) {
        let now = Instant::now();
        let mut waits = lock(&self.waits);

        waits.last_seen = Some(now);
        waits.woken_at = self.woken.load(Ordering::Acquire).then_some(now);
    }
}

pub struct Poke(Arc<Woke>);
impl Poke {
    pub fn wake(self) {
        self.0.turns.woke();
        self.0.owner.wake_by_ref(crate::waker::at_hand);
    }
}

pub struct Turning {
    pub turns: Arc<Turns>,
    waker: Option<(Arc<Woke>, Waker)>,
    #[cfg(aktor_works)]
    tick: Option<Timer>,
}
impl Turning {
    pub fn new(turns: Arc<Turns>) -> Self {
        Self {
            turns,
            waker: None,
            #[cfg(aktor_works)]
            tick: None,
        }
    }

    #[inline]
    pub fn poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        poll: impl FnOnce(&mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        let known = self.waker.as_ref();
        if known.is_none_or(|(woke, _)| !woke.owner.is(cx.waker())) {
            self.waker = Some(self.turns.waker(cx));
        }
        let Some((_, waker)) = &self.waker else {
            crate::message::consumed();
        };

        self.turns.begins();
        let cx = &mut Context::from_waker(waker);
        let polled = poll(cx);

        #[cfg(aktor_works)]
        if self.turns.is_asked() && polled.is_pending() && self.turns.step.as_millis() != 0 {
            self.turns.tick(&mut self.tick, cx);
        } else if self.tick.is_some() {
            self.tick = None;
        }
        polled
    }
}

struct Woke {
    turns: Arc<Turns>,
    owner: Theirs,
}
impl Wake for Woke {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.turns.woke();
        self.owner.pass_on();
    }
}

impl Turns {
    #[cfg(aktor_works)]
    #[cold]
    fn tick(&self, timer: &mut Option<Timer>, cx: &mut Context<'_>) {
        loop {
            let next = timer.get_or_insert_with(|| {
                let at = Instant::now() + self.step;
                lock(&self.waits).tick = Some(at);

                // The sleeper has a thread of its own, so it also wakes us in time when ours is blocked.
                #[cfg(aktor_dedicated)]
                return Box::pin(crate::executor::sleep_until(at));
                #[cfg(not(aktor_dedicated))]
                super::shutdown::timer_at(at)
            });
            if next.as_mut().poll(cx).is_pending() {
                return;
            }
            *timer = None;
        }
    }

    #[cold]
    fn waker(self: &Arc<Self>, cx: &Context<'_>) -> (Arc<Woke>, Waker) {
        let woke = Arc::new(Woke {
            turns: self.clone(),
            owner: Theirs::of(cx),
        });
        let waker = Waker::from(woke.clone());
        *lock(&self.waker) = Arc::downgrade(&woke);
        #[cfg(aktor_dedicated)]
        crate::executor::polls_with(cx.waker(), &waker);

        (woke, waker)
    }
}
