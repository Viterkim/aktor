use crate::operation::AktorOperation;
use alloc::boxed::Box;

pub type AktorEach<S> = Box<dyn FnMut(&mut S, AktorOperation) + Send>;

pub struct CallHooks<S: ?Sized> {
    pub before_each: Option<AktorEach<S>>,
    pub after_each: Option<AktorEach<S>>,
}
impl<S: ?Sized> CallHooks<S> {
    pub const NONE: Self = Self {
        before_each: None,
        after_each: None,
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
