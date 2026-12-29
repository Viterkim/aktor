use super::*;
use core::{pin::Pin, ptr, task::Context};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

static TURNS: [Turn; 8] = [const { Turn::new() }; 8];

// Never use `critical_section` here. Local actors have to link without it.
struct Turn {
    task: AtomicUsize,
    lost: AtomicBool,
}
impl Turn {
    const fn new() -> Self {
        Self {
            task: AtomicUsize::new(0),
            lost: AtomicBool::new(false),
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
    mut call: Pin<&mut F>,
    stopping: impl FnOnce() -> bool,
) -> Poll<Option<F::Output>> {
    if !stopping() {
        return call.poll(cx).map(Some);
    }

    // Poll twice, a timeout can drop the lost call in the very poll that saw it.
    for _ in 0..2 {
        let (polled, lost) = watched(task(cx), || call.as_mut().poll(cx));
        if let Poll::Ready(output) = polled {
            return Poll::Ready(Some(output));
        }
        match lost {
            Some(true) => {}
            Some(false) => return Poll::Pending,
            None => {
                // All eight slots were busy. Retry or a lost call can leave us asleep forever.
                crate::waker::wake_current(cx, crate::waker::report_waker_panic);
                return Poll::Pending;
            }
        }
    }
    Poll::Ready(None)
}

fn watched<T>(task: usize, poll: impl FnOnce() -> T) -> (T, Option<bool>) {
    if let Some(turn) = Turn::of(task) {
        let outer = turn.lost.swap(false, Ordering::Relaxed);
        let polled = poll();
        return (polled, Some(turn.lost.swap(outer, Ordering::Relaxed)));
    }

    let turn = Turn::take(task);
    let polled = poll();
    let lost = turn.map(|turn| {
        let lost = turn.lost.swap(false, Ordering::Relaxed);
        turn.task.store(0, Ordering::Release);
        lost
    });
    (polled, lost)
}
