use super::*;
use std::collections::btree_map::Entry;

impl AktorAudioWorkletOwner {
    pub fn close_now(&self) -> AktorThreadClosed {
        self.control.stop();
        self.wait_until_closed()
    }

    pub fn wait_until_closed(&self) -> AktorThreadClosed {
        AktorThreadClosed {
            promise: self.control.closed(),
            wait: None,
        }
    }
}
impl Drop for AktorAudioWorkletOwner {
    fn drop(&mut self) {
        self.control.stop();
    }
}

impl Playing {
    pub fn retire(self) {
        self.retired.store(Some(self.processor));
    }
}

impl Pending {
    pub fn new(start: Start) -> Self {
        let mut starts = STARTS.guard();
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            if let Entry::Vacant(slot) = starts.entry(id) {
                slot.insert(start);
                return Self(id);
            }
        }
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        let unused = STARTS.guard().remove(&self.0);
        drop(unused);
    }
}
