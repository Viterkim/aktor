use crate::{
    AktorNext,
    message::{LocalFuture, body::Hooks, consumed},
    operation::{AktorOperation, turns::Turns},
};
use alloc::{boxed::Box, rc::Rc, vec::Vec};
use core::{
    any::Any,
    task::{Context, Poll},
};

pub type AktorEach<S> = Box<dyn FnMut(&mut S, AktorOperation)>;

pub type LocalTurns = Turns<LocalFuture<'static, ()>>;

#[cfg(aktor_instant)]
pub type WaitUntil = fn(crate::AktorInstant) -> LocalFuture<'static, ()>;

type RunTurn = dyn Fn(&mut dyn Any) -> AktorNext;

pub struct Turn {
    run: Box<RunTurn>,
    #[cfg(aktor_instant)]
    wait_until: WaitUntil,
}
impl Turn {
    pub fn new<S: 'static>(
        run: fn(&mut S) -> AktorNext,
        #[cfg(aktor_instant)] wait_until: WaitUntil,
    ) -> Self {
        Self {
            run: Box::new(move |state| run(state.downcast_mut().unwrap_or_else(|| consumed()))),
            #[cfg(aktor_instant)]
            wait_until,
        }
    }

    pub fn run(&self, state: &mut dyn Any) -> AktorNext {
        (self.run)(state)
    }
}

pub trait Job {
    fn close(&self) {}

    fn run<'s>(
        &'s self,
        state: &'s mut dyn Any,
        hooks: &'s mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> LocalFuture<'s, ()>;
}

#[cfg(aktor_cross_core)]
pub trait Interval: Job {
    fn arm(&self);
    fn due(&self, cx: &mut Context<'_>) -> bool;
}

pub enum Intervals {
    Tasks(Vec<Rc<dyn Any>>),
    #[cfg(aktor_cross_core)]
    OnOwner(Vec<Rc<dyn Interval>>),
}

pub struct CallHooks<S: ?Sized> {
    pub before_each: Option<AktorEach<S>>,
    pub after_each: Option<AktorEach<S>>,
    pub turn: Option<Turn>,
    pub intervals: Intervals,
}
impl<S: 'static> CallHooks<S> {
    pub fn untyped(self) -> CallHooks<dyn Any> {
        fn each<S: 'static>(mut run: AktorEach<S>) -> AktorEach<dyn Any> {
            Box::new(move |state, operation| {
                run(
                    state.downcast_mut().unwrap_or_else(|| consumed()),
                    operation,
                );
            })
        }

        CallHooks {
            before_each: self.before_each.map(each),
            after_each: self.after_each.map(each),
            turn: self.turn,
            intervals: self.intervals,
        }
    }
}
impl<S: ?Sized> CallHooks<S> {
    pub const NONE: Self = Self {
        before_each: None,
        after_each: None,
        turn: None,
        intervals: Intervals::Tasks(Vec::new()),
    };

    #[inline]
    pub fn poll_turn(&self, turns: &mut LocalTurns, cx: &mut Context<'_>) -> Poll<()> {
        self.turn.as_ref().map_or(Poll::Pending, |_turn| {
            turns.poll(
                cx,
                #[cfg(aktor_instant)]
                _turn.wait_until,
            )
        })
    }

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
    [] Turn;
    [] Intervals;
    [S: ?Sized] CallHooks<S>;
}
