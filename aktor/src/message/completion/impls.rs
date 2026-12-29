use super::*;
use crate::{
    lock::{MutexGuard, lock},
    message::consumed,
    waker::report_waker_panic,
};
use core::mem::replace;

impl<O, E> Default for Completion<O, E> {
    fn default() -> Self {
        Self::new(StoredWaker::default())
    }
}
impl<O, E> Completion<O, E> {
    pub fn new(waiting: StoredWaker) -> Self {
        Self(Mutex::new(Progress::Waiting(waiting)))
    }

    pub fn finish(&self, output: Result<O, E>) {
        let mut progress = lock(&self.0);
        let waiting = match &mut *progress {
            Progress::Waiting(waiting) => waiting.take(),
            Progress::Ready(_) | Progress::Abandoned | Progress::Consumed => return,
        };

        *progress = Progress::Ready(output);
        drop(progress);

        waiting.wake(report_waker_panic);
    }

    pub fn poll(&self, waker: &Waker) -> Poll<Result<O, E>> {
        self.poll_with(waker, Waker::clone)
    }

    pub fn poll_with(
        &self,
        waker: &Waker,
        clone: impl FnOnce(&Waker) -> Waker,
    ) -> Poll<Result<O, E>> {
        let replacement;
        let mut progress = lock(&self.0);

        if let Progress::Waiting(waiting) = &*progress {
            if waiting.is(waker) {
                return Poll::Pending;
            }

            drop(progress);
            replacement = StoredWaker::from(clone(waker));
            progress = lock(&self.0);

            if let Progress::Waiting(waiting) = &mut *progress {
                let previous = waiting.replace(replacement);
                drop(progress);
                drop(previous);
                return Poll::Pending;
            }
        }

        Poll::Ready(Self::take_ready(progress))
    }

    pub fn try_take(&self) -> Option<Result<O, E>> {
        let progress = lock(&self.0);
        if let Progress::Waiting(_) = *progress {
            return None;
        }

        Some(Self::take_ready(progress))
    }

    fn take_ready(mut progress: MutexGuard<'_, Progress<O, E>>) -> Result<O, E> {
        let old = replace(&mut *progress, Progress::Consumed);
        drop(progress);

        match old {
            Progress::Ready(output) => output,
            Progress::Waiting(_) | Progress::Abandoned | Progress::Consumed => consumed(),
        }
    }

    pub fn abandon(&self) {
        let old = replace(&mut *lock(&self.0), Progress::Abandoned);
        drop(old);
    }
}
