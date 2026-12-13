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
use crate::queue::submit::Submission;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use parking_lot::Mutex;
use std::sync::Arc;

#[must_use = "await the request, push it, send it or cast it"]
pub struct AktorRequest<S, O> {
    state: RequestState<S, O>,
    reply: AktorReply<O>,
}

enum RequestState<S, O> {
    Fresh {
        sender: Arc<crate::queue::HandleInner<Message<S>>>,
        operation: crate::operation::AktorOperation,
        packet: Arc<dyn Prepared<S, O>>,
    },
    Active(Submission<Message<S>>),
}

trait Prepared<S, O>: Job<S> + Answer<O> {}
impl<S, O, P: Job<S> + Answer<O>> Prepared<S, O> for P {}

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

pub(crate) struct Message<S> {
    pub operation: crate::operation::AktorOperation,
    job: Arc<dyn Job<S>>,
    finished: bool,
    reply: bool,
}

trait Job<S>: Send + Sync {
    fn run<'a>(
        &'a self,
        state: &'a mut S,
        hooks: &'a mut crate::operation::hooks::CallHooks<S>,
        operation: crate::operation::AktorOperation,
        reply: bool,
    ) -> LocalFuture<'a, ()>;
    fn close(&self, reply: bool);
}

struct Packet<F, I, O> {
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
