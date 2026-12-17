mod impls;

use crate::lock::Lock;
use core::task::Waker;

pub struct Waiter {
    waker: Lock<Option<Waker>>,
}

// Tokio's block_on waker and its clone can point at two copies of the same vtable,
// then will_wake says no on every poll.
#[inline]
pub fn same(old: &Waker, new: &Waker) -> bool {
    old.will_wake(new) || (old.data() == new.data() && old.vtable() == new.vtable())
}
