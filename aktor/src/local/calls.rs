use crate::{
    report::{PushWatch, piled_up},
    room::trim_queue,
};
use alloc::collections::VecDeque;

pub struct Calls<M> {
    slots: VecDeque<Slot<M>>,
    waiting: VecDeque<(u64, M)>,
    pub services: VecDeque<M>,
    first: First,
    occupied: usize,
    last_id: u64,
    intervals: usize,
    capacity: usize,
    pub watch: PushWatch,
}

enum First {
    Call,
    Service,
    Interval,
}

enum Slot<M> {
    Call(u64, M),
    Interval(M),
    Pushed(M),
}

impl<M> Calls<M> {
    pub fn new(capacity: usize) -> Self {
        Self {
            slots: VecDeque::new(),
            waiting: VecDeque::new(),
            services: VecDeque::new(),
            first: First::Call,
            occupied: 0,
            last_id: 0,
            intervals: 0,
            capacity,
            watch: Default::default(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty() && self.services.is_empty()
    }

    pub fn enter(&mut self, message: M) -> u64 {
        self.last_id += 1;

        if self.occupied == self.capacity {
            self.waiting.push_back((self.last_id, message));
        } else {
            self.occupied += 1;
            self.slots.push_back(Slot::Call(self.last_id, message));
        }
        self.last_id
    }

    pub fn tick(&mut self, message: M) {
        self.intervals += 1;
        self.slots.push_back(Slot::Interval(message));
    }

    pub fn withdraw(&mut self, id: u64) -> Option<M> {
        if let Ok(at) = self.waiting.binary_search_by_key(&id, |(call, _)| *call) {
            return self.waiting.remove(at).map(|(_, message)| message);
        }

        let at = self.slots.iter().position(|slot| match slot {
            Slot::Call(call, _) => *call == id,
            Slot::Interval(_) | Slot::Pushed(_) => false,
        })?;
        let (Slot::Call(_, message) | Slot::Interval(message) | Slot::Pushed(message)) =
            self.slots.remove(at)?;

        self.release_slot();
        Some(message)
    }

    fn release_slot(&mut self) {
        match self.waiting.pop_front() {
            Some((id, message)) => {
                self.slots.push_back(Slot::Call(id, message));
                trim_queue(&mut self.waiting);
            }
            None => self.occupied -= 1,
        }
    }

    pub fn push(&mut self, message: M) -> Option<usize> {
        self.slots.push_back(Slot::Pushed(message));
        self.piled_up()
    }

    pub fn pushes(&self) -> impl Iterator<Item = &M> {
        self.slots.iter().filter_map(|slot| match slot {
            Slot::Pushed(message) => Some(message),
            Slot::Call(..) | Slot::Interval(_) => None,
        })
    }

    pub fn piled_up(&self) -> Option<usize> {
        let waiting = self.slots.len() - self.intervals;

        piled_up(waiting, self.capacity).then_some(waiting)
    }

    #[cfg(aktor_cross_core)]
    pub fn take_interval_turn(&mut self) -> bool {
        match self.first {
            First::Call if !self.is_empty() => return false,
            First::Service if !self.services.is_empty() => return false,
            First::Call | First::Service | First::Interval => {}
        }

        self.first = First::Call;
        true
    }

    pub fn pop_front(&mut self) -> Option<M> {
        if (matches!(self.first, First::Service) || self.slots.is_empty())
            && let Some(message) = self.services.pop_front()
        {
            self.first = First::Interval;
            trim_queue(&mut self.services);
            return Some(message);
        }

        let next = self.slots.pop_front()?;
        trim_queue(&mut self.slots);
        self.first = First::Service;
        match next {
            Slot::Call(_, message) => {
                self.release_slot();
                Some(message)
            }
            Slot::Interval(message) => {
                self.intervals -= 1;
                Some(message)
            }
            Slot::Pushed(message) => Some(message),
        }
    }

    pub fn take(&mut self) -> Self {
        let empty = Self::new(self.capacity);
        core::mem::replace(self, empty)
    }

    pub fn into_messages(self) -> impl Iterator<Item = M> {
        self.slots
            .into_iter()
            .map(|slot| match slot {
                Slot::Call(_, message) | Slot::Interval(message) | Slot::Pushed(message) => message,
            })
            .chain(self.waiting.into_iter().map(|(_, message)| message))
            .chain(self.services)
    }
}
