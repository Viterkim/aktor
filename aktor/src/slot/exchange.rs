use super::Entry;
use core::sync::atomic::{AtomicBool, Ordering};
use crossbeam_utils::atomic::AtomicCell;

pub struct Exchange<T> {
    middle: Spare<T>,
    writer: Spare<T>,
    reader: Spare<T>,
    fresh: AtomicBool,
}

type Spare<T> = AtomicCell<Option<Box<Entry<T>>>>;

impl<T> Default for Exchange<T> {
    fn default() -> Self {
        const {
            assert!(Spare::<T>::is_lock_free());
        }

        Self {
            middle: AtomicCell::new(Some(Box::new(Entry::new(None)))),
            writer: AtomicCell::new(Some(Box::new(Entry::new(None)))),
            reader: AtomicCell::new(Some(Box::new(Entry::new(None)))),
            fresh: AtomicBool::new(false),
        }
    }
}
impl<T> Exchange<T> {
    pub fn write(&self, value: Option<T>) -> Option<T> {
        let Some(mut outgoing) = self.writer.take() else {
            return value;
        };
        *outgoing = Entry::new(value);

        // The reader can drop between `is_finished()` and the swap. Take our own box back then.
        let mut incoming = self
            .middle
            .swap(Some(outgoing))
            .or_else(|| self.middle.take());
        self.fresh.store(true, Ordering::Release);

        let previous = incoming
            .as_deref_mut()
            .map(|entry| core::mem::replace(entry, Entry::new(None)));
        self.writer.store(incoming);
        previous.and_then(Entry::previous)
    }

    pub fn update(&self, current: &mut Option<T>) {
        if !self.fresh.load(Ordering::Relaxed) || !self.fresh.swap(false, Ordering::Acquire) {
            return;
        }

        let mut incoming = self.middle.swap(self.reader.take());
        if let Some(entry) = &mut incoming {
            entry.update(current);

            // Move the old settings back on the next read or the writer needs two sends to get them back.
            if entry.value.is_some() {
                self.fresh.swap(true, Ordering::Acquire);
            }
        }

        self.reader.store(incoming);
    }

    pub fn close_reader(&self) {
        drop(self.middle.take());
    }

    pub fn empty_after_close(&self) -> bool {
        let last = self.middle.take();
        let empty = last.as_deref().is_none_or(|entry| !entry.unread);
        self.middle.store(last);
        empty
    }
}
