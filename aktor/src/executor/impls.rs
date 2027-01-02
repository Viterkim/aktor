use super::*;
use crate::{AktorWaited, group::shutdown_deadline, slot::native::Parker, turn, waker, work::Work};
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
    pub fn new(backend: crate::owner::ThreadBackend) -> ErResult<Self, BuildRuntimeErr> {
        Parker::prepare().er(())?;

        match backend {
            #[cfg(aktor_std_thread)]
            crate::owner::ThreadBackend::Std => Ok(Self::Std),
            #[cfg(aktor_tokio)]
            crate::owner::ThreadBackend::Tokio => {
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                if let Some(work) = Work::current_context() {
                    runtime.on_thread_start(move || work.set_thread());
                    runtime.on_thread_stop(Work::clear_thread);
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

    #[cfg(aktor_tokio)]
    pub fn shutdown_runtime(self) -> Option<std::thread::JoinHandle<()>> {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio(runtime) => {
                let (shutdown_tx, shutdown_rx) = channel();
                let timer = shutdown_timer(runtime.handle(), shutdown_tx.clone());
                let work = Work::current_context();
                let thread = std::thread::Builder::new()
                    .name("aktor runtime".into())
                    .spawn(move || {
                        let _own = work.as_ref().map(Work::enter_thread);
                        drop(runtime);
                        let _ = shutdown_tx.send(());
                    });
                let _ = shutdown_rx.recv();
                drop(timer);

                thread.ok()
            }
            #[cfg(aktor_tokio)]
            Self::On(_) => None,
            #[cfg(aktor_std_thread)]
            Self::Std => None,
        }
    }
}

// Tokio's `Runtime::drop` wakes timers after dropping async tasks and before waiting for `spawn_blocking`.
#[cfg(aktor_tokio)]
fn shutdown_timer(
    runtime: &tokio::runtime::Handle,
    shutdown_tx: Sender<()>,
) -> Pin<Box<tokio::time::Sleep>> {
    struct NotifyShutdown(Sender<()>);
    impl Wake for NotifyShutdown {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    let _inside = runtime.enter();
    let forever = Duration::from_secs(30 * 365 * 24 * 60 * 60);
    let mut timer = Box::pin(tokio::time::sleep(forever));
    let waker = Waker::from(Arc::new(NotifyShutdown(shutdown_tx)));
    let _ = timer.as_mut().poll(&mut Context::from_waker(&waker));

    timer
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
    waker: RefCell<Waker>,
    in_set: Cell<bool>,
    timers: RefCell<BTreeMap<(Instant, usize), Waker>>,
}
impl Turn {
    fn current() -> Option<Rc<Self>> {
        TURN.try_with(|current| current.borrow().clone())
            .unwrap_or_default()
    }

    fn has_waker(&self, waker: &Waker) -> bool {
        waker::same(&self.waker.borrow(), waker)
    }

    fn next(&self) -> Option<Instant> {
        loop {
            let mut timers = self.timers.borrow_mut();
            let first = timers.first_entry()?;
            let (deadline, _) = *first.key();
            if deadline > Instant::now() {
                return Some(deadline);
            }

            let waker = first.remove();
            drop(timers);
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
            timers: RefCell::default(),
        });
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
    deadline: Instant,
    id: usize,
}
impl Alarm {
    fn new(deadline: Instant) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);

        Self {
            deadline,
            id: NEXT.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn set(&self, waker: &Waker) -> bool {
        match Turn::current() {
            Some(turn) if turn.has_waker(waker) => {
                turn.timers
                    .borrow_mut()
                    .insert((self.deadline, self.id), waker.clone());
                true
            }
            Some(_) | None => false,
        }
    }
}
impl Drop for Alarm {
    fn drop(&mut self) {
        if let Some(turn) = Turn::current() {
            let waker = turn.timers.borrow_mut().remove(&(self.deadline, self.id));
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

pub fn poll_set<R>(waker: &Waker, poll: impl FnOnce() -> R) -> R {
    let Some(turn) = Turn::current() else {
        return poll();
    };

    let _within = Within {
        turn: &turn,
        in_set: turn.in_set.replace(turn.has_waker(waker)),
        waker: None,
    };
    poll()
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

/// Block on a future, e.g. `aktor_block_on(app.close_now())`. Use `.await` in async code.
pub fn aktor_block_on<F: Future>(future: F) -> F::Output {
    // Track wakes per call because a nested block_on or thread::park can consume the thread's token.
    let wake = Arc::new(ThreadWake {
        parker: Parker::current(),
        notified: AtomicBool::new(false),
    });
    let waker = Waker::from(wake.clone());
    let _blocks = turn::blocks();
    let entered = Entered::new(waker.clone());
    let mut context = Context::from_waker(&waker);
    // Tokio only replenishes the task's budget when it yields, and we're blocking the thread.
    #[cfg(aktor_tokio)]
    let future = tokio::task::unconstrained(future);
    let mut future = pin!(future);

    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }

        loop {
            let next = entered.turn.next();
            if wake.notified.swap(false, Ordering::Acquire) {
                break;
            }
            if let Some(closing) = Work::take_deferred_shutdown() {
                aktor_block_on(closing);
                break;
            }
            wake.parker.park(next);
        }
    }
}

/// [`aktor_block_on`] with a timeout. Timing out drops the future and cancels a call that's
/// still queued unless you used `.push()`. Pass `&mut reply` to keep waiting later.
///
/// `aktor_block_for(limit, stop.stopped())` sleeps until a stop or the timeout.
/// A stop interrupts a `CanBeCut` thread's wait with `Stopped`. A `MustFinish` thread
/// can keep waiting up to the shutdown deadline, so here it can return `Ready(())`.
pub fn aktor_block_for<F: Future>(limit: Duration, future: F) -> AktorWaited<F::Output> {
    let work = Work::current();
    let mut cut = work.as_ref().map(Work::until_cut);
    let mut timeout = pin!(sleep_until(shutdown_deadline(Instant::now(), limit)));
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

        timeout.as_mut().poll(cx).map(|()| AktorWaited::TimedOut)
    }))
}

pub fn in_async_code() -> bool {
    #[cfg(aktor_tokio)]
    if tokio_polls(&mut Context::from_waker(Waker::noop()), 256) {
        return true;
    }

    Turn::current().is_some()
}

// Checking for a runtime would count `spawn_blocking` as async. Only a task runs out of budget.
// Dropping the guards restores the task's budget.
#[cfg(aktor_tokio)]
fn tokio_polls(cx: &mut Context<'_>, remaining: u32) -> bool {
    match tokio::task::coop::poll_proceed(cx) {
        Poll::Pending => true,
        Poll::Ready(_budget) => remaining != 0 && tokio_polls(cx, remaining - 1),
    }
}

pub async fn sleep_until(deadline: Instant) {
    sleep_or(deadline, timer_thread(deadline)).await;
}

pub async fn sleep_or(deadline: Instant, other: impl Future<Output = ()>) {
    let alarm = Alarm::new(deadline);
    let mut other = pin!(other);

    poll_fn(|cx| {
        if !alarm.set(cx.waker()) {
            // A panicking waker would kill the timer thread for the whole process.
            let guarded = waker::guarded_waker(cx, waker::report_waker_panic);
            return other.as_mut().poll(&mut Context::from_waker(&guarded));
        }

        if deadline > Instant::now() {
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
