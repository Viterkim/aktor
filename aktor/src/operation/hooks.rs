use crate::{AktorNext, message::body::Hooks, operation::AktorOperation};
use alloc::boxed::Box;
use core::{
    any::Any,
    task::{Context, Poll},
};

pub type AktorEach<S> = Box<dyn FnMut(&mut S, AktorOperation) + Send>;

/// On a task it's pending while the call before still has the state.
pub type Turn = Box<dyn FnMut(&mut dyn Any, &Context<'_>) -> Poll<AktorNext> + Send>;

pub struct CallHooks<S: ?Sized> {
    pub before_each: Option<AktorEach<S>>,
    pub after_each: Option<AktorEach<S>>,
    pub turn: Option<Turn>,
}
impl<S: ?Sized> CallHooks<S> {
    pub const NONE: Self = Self {
        before_each: None,
        after_each: None,
        turn: None,
    };

    pub fn before(&mut self, state: &mut S, operation: AktorOperation) {
        if let Some(before) = &mut self.before_each {
            before(state, operation);
        }
    }

    pub fn after(&mut self, state: &mut S, operation: AktorOperation) {
        if let Some(after) = &mut self.after_each {
            after(state, operation);
        }
    }
}
impl CallHooks<dyn Any> {
    pub fn around(&mut self) -> Option<&mut dyn Hooks> {
        if self.before_each.is_none() && self.after_each.is_none() {
            return None;
        }
        Some(self)
    }
}
impl Hooks for CallHooks<dyn Any> {
    fn before(&mut self, state: &mut dyn Any, operation: AktorOperation) {
        self.before(state, operation);
    }

    fn after(&mut self, state: &mut dyn Any, operation: AktorOperation) {
        self.after(state, operation);
    }
}

shows! {
    [S: ?Sized] CallHooks<S>;
}
