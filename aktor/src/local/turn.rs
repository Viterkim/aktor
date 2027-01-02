use super::*;
use core::{pin::Pin, ptr, task::Context};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

static TURNS: [Turn; 8] = [const { Turn::new() }; 8];

// Never use `critical_section` here. Local actors have to link without it.
struct Turn {
    task: AtomicUsize,
    lost: AtomicBool,
    stopping: AtomicBool,
    cut: AtomicBool,
    observed: AtomicBool,
}
impl Turn {
    const fn new() -> Self {
        Self {
            task: AtomicUsize::new(0),
            lost: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            cut: AtomicBool::new(false),
            observed: AtomicBool::new(false),
        }
    }

    fn of(task: usize) -> Option<&'static Self> {
        TURNS
            .iter()
            .find(|turn| turn.task.load(Ordering::Acquire) == task)
    }

    fn take(task: usize) -> Option<&'static Self> {
        TURNS.iter().find(|turn| {
            let taken = turn
                .task
                .compare_exchange(0, task, Ordering::AcqRel, Ordering::Relaxed);
            taken.is_ok()
        })
    }
}

fn task(cx: &Context<'_>) -> usize {
    let waker = cx.waker();
    waker
        .data()
        .addr()
        .wrapping_add(ptr::from_ref(waker.vtable()).addr())
}

impl Dead {
    pub fn new(_: AktorOperation) -> Self {
        Self
    }

    pub fn fresh(&self) -> Self {
        Self
    }

    pub fn pending<T>(&mut self, cx: &mut Context<'_>) -> Poll<T> {
        if let Some(turn) = Turn::of(task(cx)) {
            turn.lost.store(true, Ordering::Relaxed);
        }
        Poll::Pending
    }
}

pub fn poll_turn<F: Future + ?Sized>(
    cx: &mut Context<'_>,
    call: Pin<&mut F>,
    stopping: impl FnOnce() -> bool,
) -> Poll<Option<F::Output>> {
    poll_watched(cx, call, stopping(), false, false)
}

pub(crate) fn stopping(cx: &Context<'_>) -> bool {
    Turn::of(task(cx)).is_some_and(|turn| turn.stopping.load(Ordering::Relaxed))
}

pub(crate) fn poll_cut(cx: &Context<'_>, waited: bool) -> Option<Poll<()>> {
    let turn = Turn::of(task(cx))?;
    turn.cut.load(Ordering::Relaxed).then(|| {
        if turn.observed.swap(true, Ordering::Relaxed) && !waited {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
}

pub fn poll_task<F: Future + ?Sized>(
    cx: &mut Context<'_>,
    call: Pin<&mut F>,
    stopping: bool,
    cut: bool,
) -> Poll<Option<F::Output>> {
    poll_watched(cx, call, stopping, true, cut)
}

fn poll_watched<F: Future + ?Sized>(
    cx: &mut Context<'_>,
    mut call: Pin<&mut F>,
    stopping: bool,
    standalone: bool,
    cut: bool,
) -> Poll<Option<F::Output>> {
    if !stopping {
        return call.poll(cx).map(Some);
    }

    // Poll twice because a timeout can drop the lost call during the first poll.
    for _ in 0..2 {
        let (polled, lost) = watched(task(cx), standalone, cut, || call.as_mut().poll(cx));
        if let Poll::Ready(output) = polled {
            return Poll::Ready(Some(output));
        }
        match lost {
            Some(true) => {}
            Some(false) => return Poll::Pending,
            None => {
                // All eight slots were busy. Retry because a lost call won't wake the task.
                crate::waker::wake_current(cx, crate::waker::report_waker_panic);
                return Poll::Pending;
            }
        }
    }
    Poll::Ready(None)
}

fn watched<T>(
    task: usize,
    standalone: bool,
    cut: bool,
    poll: impl FnOnce() -> T,
) -> (T, Option<bool>) {
    let outer = Turn::of(task);
    let Some(turn) = outer.or_else(|| Turn::take(task)) else {
        return (poll(), None);
    };

    let lost = turn.lost.swap(false, Ordering::Relaxed);
    let previous = turn.stopping.swap(standalone, Ordering::Relaxed);
    let cutting = turn.cut.swap(cut, Ordering::Relaxed);
    let observed = turn.observed.swap(false, Ordering::Relaxed);
    let polled = poll();

    turn.observed.store(observed, Ordering::Relaxed);
    turn.cut.store(cutting, Ordering::Relaxed);
    turn.stopping.store(previous, Ordering::Relaxed);
    let lost = turn.lost.swap(lost, Ordering::Relaxed);
    if outer.is_none() {
        turn.task.store(0, Ordering::Release);
    }
    (polled, Some(lost))
}
