mod dispatch;
mod event;
mod impls;
mod latest;
mod request;
#[cfg(all(test, feature = "std"))]
mod tests;

pub(crate) use impls::channel;
pub use latest::{AktorCrossCoreLatestResults, AktorCrossCoreLatestSender};

use crate::{
    local::{Calls, Dead, Job, OwnerFailure, hooks::CallHooks},
    lock::{self, Lock},
    message::{LocalFuture, ReplyStatus},
    operation::AktorOperation,
    waker::{Payload, Theirs, Waiter},
};
use alloc::{boxed::Box, string::String, vec::Vec};
use core::{any::Any, marker::PhantomData};
use er::*;
use event::{Event, Listener};
use portable_atomic::{AtomicBool, Ordering};
use portable_atomic_util::{Arc, Weak};

pub struct AktorCrossCore<S, Role = (), Member = crate::ActorId> {
    membership: Member,
    inner: Arc<Inner>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

pub struct WeakHandle<S, Role = (), Member = crate::ActorId> {
    membership: Member,
    inner: Weak<Inner>,
    role: PhantomData<fn(S) -> (S, Role)>,
}

pub(crate) type Inbox = Arc<Inner>;

#[derive(Clone, Copy, Er)]
pub enum OwnerError {
    Setup,
    Completion,
}

#[derive(Clone)]
pub struct Completion {
    status: Arc<Status>,
}

#[must_use = "await the request or push it"]
pub struct AktorCrossCoreRequest<'a, S, I, O, Role = ()> {
    role: PhantomData<fn(S, I) -> Role>,
    operation: AktorOperation,
    pending: Option<Box<dyn Job + Send>>,
    // Drop the reply first, otherwise the call that leaves the line wakes the caller who's just dropping this.
    reply: AktorCrossCoreReply<O>,
    place: Place<'a>,
}

struct Place<'a> {
    inner: &'a Inner,
    id: Option<u64>,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorCrossCoreReply<O> {
    closed: Option<Listener>,
    answer: Arc<Answer<O>>,
    status: ReplyStatus,
    dead: Dead,
}

pub(crate) struct Inner {
    queue: Lock<Queue>,
    completed: AtomicBool,
    polling: AtomicBool,
    status: Arc<Status>,
}

struct Queue {
    owner: Theirs,
    idle: bool,
    open: bool,
    handles: usize,
    grace: Option<core::time::Duration>,
    stuck: Option<crate::report::Stuck>,
    calls: Calls<Message>,
}

struct Status {
    state: Lock<Progress>,
    changed: Arc<Event>,
}

struct EmbassyCalls {
    name: String,
    on_failure: fn((crate::AktorFailure, String)),
    warned: alloc::collections::BTreeSet<&'static core::panic::Location<'static>>,
}

#[derive(Default)]
struct Progress {
    lost: bool,
    embassy: Option<EmbassyCalls>,
    // `completed` can be an error over somebody's waker or a dropped input while the actor itself closed fine.
    stopped: bool,
    completed: Option<Result<(), OwnerFailure>>,
    diagnostics: Vec<OwnerFailure>,
    lost_inputs: Vec<AktorOperation>,
}

pub(crate) struct Message {
    pub operation: AktorOperation,
    pub job: Box<dyn Job + Send>,
}

pub(crate) enum Received<T> {
    Call(Message),
    Interval(T),
    Closed,
}

struct Answer<O> {
    status: Arc<Status>,
    result: Lock<AnswerState<O>>,
}

enum AnswerState<O> {
    Waiting(Theirs),
    Ready(Option<O>),
    Abandoned,
    Consumed,
}
