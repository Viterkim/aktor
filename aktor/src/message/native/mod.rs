mod call;
mod impls;
mod latest;
#[cfg(test)]
mod tests;

pub use crate::queue::latest::{AktorLatestResults, AktorLatestSender};
#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub use call::call_async;
#[cfg(not(all(feature = "remote", unix, not(target_family = "wasm"))))]
pub(crate) use call::call_async;
#[cfg(not(target_family = "wasm"))]
pub(crate) use call::detached;
pub use impls::request::{RequestCast, RequestSend};

use super::*;
use crate::{lock::Mutex, queue::submit::Submission};
use core::{
    any::Any,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use std::sync::Arc;

#[must_use = "await the request, push it, send it or cast it"]
pub struct AktorRequest<S, O> {
    state: RequestState<S, O>,
    reply: AktorReply<O>,
}

enum RequestState<S, O> {
    Fresh {
        sender: Arc<crate::queue::HandleInner<Message>>,
        operation: crate::operation::AktorOperation,
        packet: Arc<dyn Prepared<S, O>>,
    },
    Active(Submission<Message>),
}

trait Prepared<S, O>: Job + Answer<O> {}
impl<S: 'static, F, I, O> Prepared<S, O> for Packet<S, F, I, O> where Self: Job + Answer<O> {}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorReply<O> {
    admission: Arc<crate::queue::Admission>,
    answer: Option<Arc<dyn Answer<O>>>,
    status: crate::turn::ReplyStatus,
    dead: crate::turn::DeadCall,
}

trait Answer<O>: Send + Sync {
    fn try_take(&self) -> Option<Result<O, CallLoss>>;
    fn poll(&self, context: &mut Context<'_>) -> Poll<Result<O, CallLoss>>;
    fn abandon(&self);
}

pub(crate) struct Message {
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
}

struct Packet<S, F, I, O> {
    state: PhantomData<fn(S) -> S>,
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    admission: Option<Arc<crate::queue::Admission>>,
    data: Mutex<Data<F, I, O>>,
}

struct Data<F, I, O> {
    function: Option<(F, I)>,
    completion: Completion<O>,
}

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
type CallLoss = crate::queue::CallLoss;
#[cfg(not(all(feature = "remote", unix, not(target_family = "wasm"))))]
type CallLoss = ();

enum Completion<O> {
    Waiting(Option<Waker>),
    Ready(Result<O, CallLoss>),
    Abandoned,
    Consumed,
}
