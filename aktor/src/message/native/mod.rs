mod call;
mod impls;
mod latest;
#[cfg(test)]
mod tests;

pub use crate::queue::latest::{AktorLatestResults, AktorLatestSender};
#[cfg(aktor_remote)]
pub use call::call_async;
#[cfg(all(not(aktor_remote), any(feature = "testing", test)))]
pub(crate) use call::call_async;
pub(crate) use call::{call, detached};

use super::{
    body::{Answers, Around, Body, Packed, Run},
    completion::{Answer, Completion},
    *,
};
use crate::{lock::Mutex, queue::submit::Submission};
use core::{
    any::Any,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};
use std::sync::Arc;

#[must_use = "await the request or push it"]
pub struct AktorRequest<S, O> {
    state: PhantomData<fn(S) -> S>,
    // The reply has to drop first, or the call that leaves the line wakes whoever just dropped it.
    reply: AktorReply<O>,
    submission: Submission<Message>,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorReply<O> {
    admission: Arc<crate::queue::Admission>,
    answer: Option<Arc<dyn Answer<O, CallLoss>>>,
    status: ReplyStatus,
    dead: crate::turn::DeadCall,
}

pub struct Message {
    pub operation: crate::operation::AktorOperation,
    job: Arc<dyn Job>,
    finished: bool,
    reply: bool,
}

trait Job: Send + Sync {
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut crate::operation::hooks::CallHooks<dyn Any>,
        operation: crate::operation::AktorOperation,
        reply: bool,
    ) -> LocalFuture<'a, ()>;
    fn close(&self, reply: bool);
    #[cfg(aktor_remote)]
    fn belongs_to(&self, _session: *const ()) -> bool {
        false
    }
}

struct Packet<Call, O> {
    run: Run<Call, O>,
    #[cfg(aktor_remote)]
    admission: Option<Arc<crate::queue::Admission>>,
    call: Mutex<Option<Call>>,
    completion: Completion<O, CallLoss>,
}

#[cfg(aktor_remote)]
type CallLoss = crate::queue::CallLoss;
#[cfg(not(aktor_remote))]
type CallLoss = ();
