use super::Entry;
use crossbeam_utils::atomic::AtomicCell;

// Each end has a box to trade for the one in the middle. A reader
// paused halfway through a take can't hold up the next send, or vice versa.
pub struct Exchange<T> {
    middle: Spare<T>,
    writer: Spare<T>,
    reader: Spare<T>,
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
        }
    }
}
impl<T> Exchange<T> {
    pub fn write(&self, value: Option<T>) -> Option<T> {
        let Some(mut outgoing) = self.writer.take() else {
            return value;
        };
        *outgoing = Entry::new(value);

        // The reader can leave between is_finished() and the swap. With
        // nobody left to read, the writer gets its own box back.
        let mut incoming = self
            .middle
            .swap(Some(outgoing))
            .or_else(|| self.middle.take());
        let previous = incoming
            .as_deref_mut()
            .map(|entry| core::mem::replace(entry, Entry::new(None)));
        self.writer.store(incoming);
        previous.and_then(Entry::previous)
    }

    pub fn update(&self, current: &mut Option<T>) {
        let mut incoming = self.middle.swap(self.reader.take());
        if let Some(entry) = &mut incoming {
            entry.update(current);
        }

        self.reader.store(incoming);
    }

    pub fn close_reader(&self) {
        drop(self.middle.take());
    }

    pub fn empty_after_close(&self) -> bool {
        // Only the reader is left, so the last value can go straight back.
        let last = self.middle.take();
        let empty = last.as_deref().is_none_or(|entry| !entry.unread);
        self.middle.store(last);
        empty
    }
}
