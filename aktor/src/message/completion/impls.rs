use super::*;
use crate::{lock::lock, message::consumed, waker::at_hand};
use core::mem::replace;

impl<O, E> Default for Completion<O, E> {
    fn default() -> Self {
        Self::new(Theirs::default())
    }
}
impl<O, E> Completion<O, E> {
    pub fn new(waiting: Theirs) -> Self {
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

        waiting.wake(at_hand);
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
            replacement = Theirs::from(clone(waker));
            progress = lock(&self.0);

            if let Progress::Waiting(waiting) = &mut *progress {
                let previous = waiting.replace(replacement);
                drop(progress);
                drop(previous);
                return Poll::Pending;
            }
        }

        let old = replace(&mut *progress, Progress::Consumed);

        drop(progress);

        match old {
            Progress::Ready(output) => Poll::Ready(output),
            Progress::Waiting(_) | Progress::Abandoned | Progress::Consumed => consumed(),
        }
    }

    pub fn try_take(&self) -> Option<Result<O, E>> {
        let mut progress = lock(&self.0);

        match *progress {
            Progress::Waiting(_) => return None,
            Progress::Ready(_) | Progress::Abandoned | Progress::Consumed => {}
        }

        let old = replace(&mut *progress, Progress::Consumed);

        drop(progress);

        match old {
            Progress::Ready(output) => Some(output),
            Progress::Waiting(_) | Progress::Abandoned | Progress::Consumed => consumed(),
        }
    }

    pub fn abandon(&self) {
        let old = {
            let mut progress = lock(&self.0);
            replace(&mut *progress, Progress::Abandoned)
        };

        drop(old);
    }
}
