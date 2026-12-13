use crate::report::{PushWatch, piled_up};
use alloc::collections::VecDeque;

pub struct Calls<M> {
    slots: VecDeque<Slot<M>>,
    admitted: usize,
    intervals: usize,
    capacity: usize,
    pub watch: PushWatch,
}

enum Slot<M> {
    Call(M),
    Interval(M),
    Pushed(M),
}

impl<M> Calls<M> {
    pub fn new(capacity: usize) -> Self {
        Self {
            slots: VecDeque::new(),
            admitted: 0,
            intervals: 0,
            capacity,
            watch: Default::default(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn admit(&mut self, interval: bool, message: impl FnOnce() -> M) -> bool {
        if self.admitted == self.capacity {
            return false;
        }

        let message = message();
        if interval {
            self.intervals += 1;
            self.slots.push_back(Slot::Interval(message));
        } else {
            self.slots.push_back(Slot::Call(message));
        }

        self.admitted += 1;
        true
    }

    pub fn push(&mut self, message: M) -> Option<usize> {
        self.slots.push_back(Slot::Pushed(message));
        let waiting = self.slots.len() - self.intervals;
        piled_up(waiting, self.capacity).then_some(waiting)
    }

    pub fn pop_front(&mut self) -> (Option<M>, bool) {
        let message = match self.slots.pop_front() {
            Some(Slot::Call(message)) => message,
            Some(Slot::Interval(message)) => {
                self.intervals -= 1;
                message
            }
            Some(Slot::Pushed(message)) => return (Some(message), false),
            None => return (None, false),
        };

        let was_full = self.admitted == self.capacity;
        self.admitted -= 1;
        (Some(message), was_full)
    }

    pub fn take(&mut self) -> impl Iterator<Item = M> + use<M> {
        self.admitted = 0;
        self.intervals = 0;

        core::mem::take(&mut self.slots)
            .into_iter()
            .map(|slot| match slot {
                Slot::Call(message) | Slot::Interval(message) | Slot::Pushed(message) => message,
            })
    }
}
