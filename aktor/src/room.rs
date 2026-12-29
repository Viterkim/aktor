use alloc::{collections::VecDeque, vec::Vec};

const KEPT: usize = 64;

fn room(length: usize, capacity: usize) -> Option<usize> {
    (capacity > KEPT && length < capacity / 4).then(|| (2 * length).max(KEPT))
}

pub fn trim<T>(list: &mut Vec<T>) {
    if let Some(room) = room(list.len(), list.capacity()) {
        list.shrink_to(room);
    }
}

pub fn trim_queue<T>(queue: &mut VecDeque<T>) {
    if let Some(room) = room(queue.len(), queue.capacity()) {
        queue.shrink_to(room);
    }
}
