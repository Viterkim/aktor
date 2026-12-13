use crate::operation::AktorOperation;
use alloc::{boxed::Box, rc::Rc, vec::Vec};
use core::cell::RefCell;

#[cfg(feature = "std")]
pub(crate) use crate::panic::keep_during;
#[cfg(not(feature = "std"))]
pub(crate) fn keep_during<T, R>(value: T, action: impl FnOnce() -> R) -> (T, R) {
    (value, action())
}

pub type AktorEach<S> = Box<dyn FnMut(&mut S, AktorOperation)>;

pub type IntervalCallback<S> =
    Rc<RefCell<Option<alloc::boxed::Box<dyn crate::setup::AktorIntervalLogic<S>>>>>;

pub struct CallHooks<S> {
    pub before_each: Option<AktorEach<S>>,
    pub after_each: Option<AktorEach<S>>,
    pub intervals: Vec<IntervalCallback<S>>,
}
impl<S> CallHooks<S> {
    pub const NONE: Self = Self {
        before_each: None,
        after_each: None,
        intervals: Vec::new(),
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

    pub(crate) fn before_call<F, I>(
        &mut self,
        state: &mut S,
        operation: AktorOperation,
        function: F,
        input: I,
    ) -> (F, I) {
        if let Some(before) = &mut self.before_each {
            let (function, (input, ())) =
                keep_during(function, || keep_during(input, || before(state, operation)));
            (function, input)
        } else {
            (function, input)
        }
    }

    pub(crate) fn after_call<O>(
        &mut self,
        state: &mut S,
        operation: AktorOperation,
        output: O,
    ) -> O {
        match &mut self.after_each {
            Some(after) => keep_during(output, || after(state, operation)).0,
            None => output,
        }
    }
}
