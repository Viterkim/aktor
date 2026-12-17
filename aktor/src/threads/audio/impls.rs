use super::*;
use std::collections::btree_map::Entry;

impl AktorAudioWorkletOwner {
    pub fn stop(&self) {
        self.control.stop();
    }

    pub async fn wait_until_closed(&self) {
        if let Err(error) = JsFuture::from(self.control.done()).await {
            wasm_bindgen::throw_val(error);
        }
    }
}
impl Drop for AktorAudioWorkletOwner {
    fn drop(&mut self) {
        self.stop();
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
