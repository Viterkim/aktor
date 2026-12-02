use alloc::collections::{BTreeMap, VecDeque};

pub(crate) struct Services<M> {
    slots: VecDeque<Option<(M, Option<usize>)>>,
    latest: BTreeMap<usize, usize>,
    front: usize,
    holes: usize,
}
impl<M> Default for Services<M> {
    fn default() -> Self {
        Self {
            slots: VecDeque::new(),
            latest: BTreeMap::new(),
            front: 0,
            holes: 0,
        }
    }
}
impl<M> Services<M> {
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn push(&mut self, message: M, id: Option<usize>) {
        if let Some(id) = id {
            self.latest
                .insert(id, self.front.wrapping_add(self.slots.len()));
        }
        self.slots.push_back(Some((message, id)));
    }

    pub fn cancel(&mut self, id: usize) -> Option<M> {
        let position = self.latest.remove(&id)?;
        let (message, _) = self.slots[position.wrapping_sub(self.front)].take()?;
        self.holes += 1;
        self.trim();
        Some(message)
    }

    pub fn pop_front(&mut self) -> Option<M> {
        let (message, id) = self.slots.pop_front()??;
        self.front = self.front.wrapping_add(1);
        if let Some(id) = id {
            self.latest.remove(&id);
        }
        if self.holes != 0 {
            self.trim();
        }

        Some(message)
    }

    pub fn into_messages(self) -> impl Iterator<Item = M> {
        self.slots.into_iter().flatten().map(|(message, _)| message)
    }

    fn trim(&mut self) {
        while let Some(None) = self.slots.front() {
            self.slots.pop_front();
            self.front = self.front.wrapping_add(1);
            self.holes -= 1;
        }
        while let Some(None) = self.slots.back() {
            self.slots.pop_back();
            self.holes -= 1;
        }

        if self.holes > self.slots.len() - self.holes {
            self.slots.retain(Option::is_some);
            for (index, entry) in self.slots.iter().enumerate() {
                if let Some((_, Some(id))) = entry {
                    self.latest.insert(*id, self.front.wrapping_add(index));
                }
            }
            self.holes = 0;
        }
    }
}
