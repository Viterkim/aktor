use super::*;
use crate::{group::shutdown_deadline, slot::native::Parker, turn, waker, work::Work};
use core::{
    future::{Future, poll_fn},
    pin::pin,
    task::{Context, Poll, Waker},
};
use er::*;
#[cfg(test)]
use std::io;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Wake,
    time::{Duration, Instant},
};
#[cfg(aktor_tokio)]
use std::{
    pin::Pin,
    sync::mpsc::{Sender, channel},
};

#[derive(Er)]
pub struct BuildRuntimeErr;

impl Driver {
    /// On the thread it's for, before anything else runs there.
    pub fn new(backend: crate::owner::ThreadBackend) -> ErResult<Self, BuildRuntimeErr> {
        Parker::prepare().er(())?;

        match backend {
            #[cfg(aktor_std_thread)]
            crate::owner::ThreadBackend::Std => Ok(Self::Std),
            #[cfg(aktor_tokio)]
            crate::owner::ThreadBackend::Tokio => {
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                // The `spawn_blocking` threads count for the work too, so it's only over when they're through.
                if let Some(work) = Work::here() {
                    runtime.on_thread_start(move || work.takes_thread());
                    runtime.on_thread_stop(Work::leaves_thread);
                }

                Ok(Self::Tokio(runtime.enable_all().build().er(())?))
            }
        }
    }

    pub fn clock(&self) -> crate::serve::Clock {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio(_) | Self::On(_) => crate::serve::Clock::Tokio,
            #[cfg(aktor_std_thread)]
            Self::Std => crate::serve::Clock::Std,
        }
    }

    #[cfg(aktor_tokio)]
    pub fn on(runtime: tokio::runtime::Handle) -> ErResult<Self, BuildRuntimeErr> {
        Parker::prepare().er(())?;

        Ok(Self::On(runtime))
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio(runtime) => runtime.block_on(future),
            #[cfg(aktor_tokio)]
            Self::On(runtime) => runtime.block_on(future),
            #[cfg(aktor_std_thread)]
            Self::Std => aktor_block_on(future),
        }
    }

    /// When this returns, everything that was spawned on it is dropped. Only a `spawn_blocking` can still
    /// run, and the thread you get waits for that one.
    #[cfg(aktor_tokio)]
    pub fn lets_go(self) -> Option<std::thread::JoinHandle<()>> {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio(runtime) => {
                let (tell, gone) = channel();
                let asleep = sleeps_until_gone(runtime.handle(), tell.clone());
                let work = Work::here();
                let thread = std::thread::Builder::new()
                    .name("aktor runtime".into())
                    .spawn(move || {
                        let _own = work.as_ref().map(Work::has_thread);
                        drop_runtime(runtime, &tell);
                    });
                let _ = gone.recv();
                drop(asleep);

                thread.ok()
            }
            #[cfg(aktor_tokio)]
            Self::On(_) => None,
            #[cfg(aktor_std_thread)]
            Self::Std => None,
        }
    }
}

#[cfg(aktor_tokio)]
fn drop_runtime(runtime: tokio::runtime::Runtime, tell: &Sender<()>) {
    drop(runtime);
    let _ = tell.send(());
}

/// A runtime drops its tasks first, then it wakes everybody who still sleeps on it, and then it waits for a
/// `spawn_blocking`. All of that is one `drop`, so this sleeper is how we hear of the moment in between.
#[cfg(aktor_tokio)]
fn sleeps_until_gone(
    runtime: &tokio::runtime::Handle,
    tell: Sender<()>,
) -> Pin<Box<tokio::time::Sleep>> {
    struct Gone(Sender<()>);
    impl Wake for Gone {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    let _inside = runtime.enter();
    let forever = Duration::from_secs(30 * 365 * 24 * 60 * 60);
    let mut asleep = Box::pin(tokio::time::sleep(forever));
    let waker = Waker::from(Arc::new(Gone(tell)));
    let _ = asleep.as_mut().poll(&mut Context::from_waker(&waker));

    asleep
}

#[derive(Er)]
pub(crate) struct SpawnErr {
    name: &'static str,
}
impl Spawner {
    pub(crate) fn spawn_named(
        &self,
        name: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> ErResult<(), SpawnErr> {
        #[cfg(not(any(test, aktor_std_thread)))]
        let _ = name;

        #[cfg(test)]
        let failure = check_spawn(name).er(name)?;

        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio(runtime) => {
                #[cfg(not(test))]
                runtime.spawn(future);
                #[cfg(test)]
                runtime.spawn(async move {
                    FAIL_SPAWN.with(|setting| setting.set(failure));
                    future.await;
                });

                Ok(())
            }
            #[cfg(aktor_std_thread)]
            Self::Std => {
                #[cfg(test)]
                let future = {
                    let mut future = Box::pin(future);

                    core::future::poll_fn(move |cx| {
                        let previous = FAIL_SPAWN.with(|setting| setting.replace(failure));
                        let polled = future.as_mut().poll(cx);

                        FAIL_SPAWN.with(|setting| setting.set(previous));
                        polled
                    })
                };

                super::shared::spawn(Box::pin(future)).er(name)
            }
        }
    }
}

#[cfg(test)]
pub fn check_spawn(name: &str) -> io::Result<Option<&'static str>> {
    let failure = FAIL_SPAWN.with(|failure| failure.get());

    if failure == Some(name) {
        return Err(io::Error::other("injected scheduling failure"));
    }

    Ok(failure)
}

#[cfg(test)]
thread_local! {
    pub static FAIL_SPAWN: core::cell::Cell<Option<&'static str>> = const { core::cell::Cell::new(None) };
}

struct ThreadWake {
    parker: Arc<Parker>,
    notified: AtomicBool,
}
impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.notified.swap(true, Ordering::Release) {
            self.parker.unpark();
        }
    }
}

thread_local! {
    static TURN: RefCell<Option<Rc<Turn>>> = const { RefCell::new(None) };
}

struct Turn {
    /// Its own, or the one of the job in it that runs right now.
    waker: RefCell<Waker>,
    in_set: Cell<bool>,
    times: RefCell<BTreeMap<(Instant, usize), Waker>>,
}
impl Turn {
    fn current() -> Option<Rc<Self>> {
        TURN.try_with(|current| current.borrow().clone())
            .unwrap_or_default()
    }

    fn polls(&self, waker: &Waker) -> bool {
        waker::same(&self.waker.borrow(), waker)
    }

    fn next(&self) -> Option<Instant> {
        loop {
            let mut times = self.times.borrow_mut();
            let first = times.first_entry()?;
            let (until, _) = *first.key();
            if until > Instant::now() {
                return Some(until);
            }

            let waker = first.remove();
            drop(times);
            waker.wake();
        }
    }
}

struct Entered {
    turn: Rc<Turn>,
    outer: Option<Rc<Turn>>,
}
impl Entered {
    fn new(waker: Waker) -> Self {
        let turn = Rc::new(Turn {
            waker: RefCell::new(waker),
            in_set: Cell::new(false),
            times: RefCell::default(),
        });
        // In a thread local's destructor TURN can be gone, then the timers don't find us.
        let outer = TURN
            .try_with(|current| current.replace(Some(turn.clone())))
            .unwrap_or_default();

        Self { turn, outer }
    }
}
impl Drop for Entered {
    fn drop(&mut self) {
        let outer = self.outer.take();
        drop(TURN.try_with(|current| current.replace(outer)));
    }
}

struct Alarm {
    until: Instant,
    id: usize,
}
impl Alarm {
    fn new(until: Instant) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);

        Self {
            until,
            id: NEXT.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Only when `block_on` polls us itself. An executor inside it sleeps on its own and never gets back there.
    fn set(&self, waker: &Waker) -> bool {
        match Turn::current() {
            Some(turn) if turn.polls(waker) => {
                turn.times
                    .borrow_mut()
                    .insert((self.until, self.id), waker.clone());
                true
            }
            Some(_) | None => false,
        }
    }
}
impl Drop for Alarm {
    fn drop(&mut self) {
        if let Some(turn) = Turn::current() {
            let waker = turn.times.borrow_mut().remove(&(self.until, self.id));
            drop(waker);
        }
    }
}

struct Within<'a> {
    turn: &'a Turn,
    in_set: bool,
    waker: Option<Waker>,
}
impl Drop for Within<'_> {
    fn drop(&mut self) {
        self.turn.in_set.set(self.in_set);

        if let Some(waker) = self.waker.take() {
            drop(self.turn.waker.replace(waker));
        }
    }
}

/// A `FuturesUnordered` gives every job its own waker, and `block_on` wouldn't know that one. Poll the set in here
/// and its jobs in `poll_job`, then their timers still find `block_on`.
pub fn poll_set<R>(waker: &Waker, poll: impl FnOnce() -> R) -> R {
    let Some(turn) = Turn::current() else {
        return poll();
    };

    let _within = Within {
        turn: &turn,
        in_set: turn.in_set.replace(turn.polls(waker)),
        waker: None,
    };
    poll()
}

/// For a future that puts its own waker around ours, or its timers wouldn't find `block_on`.
pub fn polls_with(outer: &Waker, waker: &Waker) {
    if let Some(turn) = Turn::current()
        && turn.polls(outer)
    {
        drop(turn.waker.replace(waker.clone()));
    }
}

pub fn poll_job<R>(waker: &Waker, poll: impl FnOnce() -> R) -> R {
    let Some(turn) = Turn::current() else {
        return poll();
    };
    if !turn.in_set.replace(false) {
        return poll();
    }

    let _within = Within {
        turn: &turn,
        in_set: true,
        waker: Some(turn.waker.replace(waker.clone())),
    };
    poll()
}

/// Waits for a future on this thread, for a program without async. `aktor_main(..)`, a call to an actor and
/// `close_now()` all work in it. Inside of async code you `.await` them.
pub fn aktor_block_on<F: Future>(future: F) -> F::Output {
    // Nested block_on or user parks can eat the thread's park token, so track wakes per call.
    let wake = Arc::new(ThreadWake {
        parker: Parker::current(),
        notified: AtomicBool::new(false),
    });
    let waker = Waker::from(wake.clone());
    let entered = Entered::new(waker.clone());
    let mut context = Context::from_waker(&waker);
    // Inside of a tokio task its budget runs out, and that only comes back when the task itself yields.
    #[cfg(aktor_tokio)]
    let future = tokio::task::unconstrained(future);
    let mut future = pin!(future);

    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }

        // A future that wakes itself all the time never lets us sleep, and the times in it still have to come.
        loop {
            let next = entered.turn.next();
            if wake.notified.swap(false, Ordering::Acquire) {
                break;
            }
            if let Some(closing) = crate::work::Work::closing_here() {
                aktor_block_on(closing);
                break;
            }
            wake.parker.park(next);
        }
    }
}

/// [`aktor_block_on`] with a limit. The future is dropped when that's over, so a call that no actor started yet
/// doesn't run anymore. Give it a `&mut reply` to go on waiting later.
///
/// `aktor_block_for(limit, stop.stopped())` is a sleep that a stop wakes up.
///
/// In a thread with `CanBeCut` it's `Stopped` as soon as that one is stopped. A `MustFinish` still waits here, up to
/// the limit or the end of its grace.
pub fn aktor_block_for<F: Future>(limit: Duration, future: F) -> AktorWaited<F::Output> {
    let work = Work::current();
    let mut cut = work.as_ref().map(Work::until_cut);
    let mut late = pin!(sleep_until(shutdown_deadline(Instant::now(), limit)));
    let mut future = pin!(future);

    aktor_block_on(poll_fn(|cx| {
        if cut
            .as_mut()
            .is_some_and(|cut| pin!(cut).poll(cx).is_ready())
        {
            return Poll::Ready(AktorWaited::Stopped);
        }
        if let Poll::Ready(value) = turn::poll_limited(|| future.as_mut().poll(cx)) {
            return Poll::Ready(AktorWaited::Ready(value));
        }

        late.as_mut().poll(cx).map(|()| AktorWaited::TimedOut)
    }))
}

pub fn in_async_code() -> bool {
    #[cfg(aktor_tokio)]
    if tokio_polls(&mut Context::from_waker(Waker::noop()), 256) {
        return true;
    }

    Turn::current().is_some()
}

/// tokio only says that there's a runtime, and `spawn_blocking` has that too. But only what it polls has a budget
/// that runs out, and what we take of it here goes back on the way out.
#[cfg(aktor_tokio)]
fn tokio_polls(cx: &mut Context<'_>, left: u32) -> bool {
    match tokio::task::coop::poll_proceed(cx) {
        Poll::Pending => true,
        Poll::Ready(_goes_back) => left != 0 && tokio_polls(cx, left - 1),
    }
}

pub async fn sleep_until(deadline: Instant) {
    sleep_or(deadline, timer_thread(deadline)).await;
}

/// `other` is for when it isn't our `block_on` that polls this.
pub async fn sleep_or(until: Instant, other: impl Future<Output = ()>) {
    let alarm = Alarm::new(until);
    let mut other = pin!(other);

    poll_fn(|cx| {
        if !alarm.set(cx.waker()) {
            // One waker that panics on the timer thread kills it, and then every timer in the process panics too.
            let ours = waker::ours(cx, waker::at_hand);
            return other.as_mut().poll(&mut Context::from_waker(&ours));
        }

        if until > Instant::now() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

async fn timer_thread(deadline: Instant) {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());

        if remaining.is_zero() {
            return;
        }

        futures_timer::Delay::new(remaining.min(Duration::from_secs(86_400))).await;
    }
}
