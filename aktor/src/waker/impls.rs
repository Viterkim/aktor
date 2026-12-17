use super::*;
use crate::lock;
use core::task::Context;

impl Default for Waiter {
    fn default() -> Self {
        Self {
            waker: lock::new(None),
        }
    }
}
impl Waiter {
    pub fn replacement(&self, cx: &Context<'_>) -> Option<Waker> {
        let registered = lock::with(&self.waker, |waker| {
            waker.as_ref().is_some_and(|old| same(old, cx.waker()))
        });

        (!registered).then(|| cx.waker().clone())
    }

    pub fn replace(&self, replacement: Waker) -> Option<Waker> {
        lock::with(&self.waker, |waker| waker.replace(replacement))
    }

    pub fn take(&self) -> Option<Waker> {
        lock::with(&self.waker, Option::take)
    }
}
