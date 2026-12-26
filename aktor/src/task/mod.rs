pub mod hooks;

mod dispatch;
mod impls;
mod latest;
mod launch;
mod request;

#[cfg(aktor_tokio)]
pub(crate) use launch::start;
#[cfg(feature = "bevy")]
pub(crate) use launch::start_on;
pub use request::AktorOnTaskReply;

use crate::{
    AktorKillSwitch,
    lock::{Mutex, lock},
    message::{body::SendFuture, completion::Completion},
    operation::{AktorOperation, hooks::CallHooks},
    owner_tasks::JobOwner,
    queue::HandleInner,
    serve::Clock,
    waker::{Payload, Theirs},
};
use core::{
    any::Any,
    future::{Future, poll_fn},
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll, ready},
};
use request::Prepared;
use std::sync::Arc;
use tokio::sync::oneshot;

pub(crate) struct TaskOwner {
    running: Option<Serving>,
    owner: Arc<JobOwner>,
}

// These drop in order, the group counts the actor as running until life goes.
struct Serving {
    serving: TaskOwnerFuture,
    polls: crate::group::Polls,
    _mailbox: Arc<HandleInner<Message>>,
    #[cfg(not(target_family = "wasm"))]
    _life: crate::group::ThreadLife,
}

/// The handle of an actor on a `TokioTask` or a `BevyTask`, there its state has to be `Send`.
pub struct AktorOnTask<S, Role = ()> {
    pub(crate) inner: Arc<HandleInner<Message>>,
    kill: AktorKillSwitch,
    role: PhantomData<fn(S) -> (S, Role)>,
}

pub struct AktorOnTaskState<S> {
    // Moving S inline would put the whole actor in every queued future.
    value: Option<Box<S>>,
    owner: Owner<S>,
}

type Owner<S> = Arc<ReturnSlot<S>>;

struct ReturnSlot<S> {
    slot: Mutex<Slot<S>>,
    job_owner: Arc<dyn DropFailed>,
    // Shutdown waits until Drop has reported any panic from the state.
    _released: oneshot::Receiver<()>,
}

// One impl, looks pointless. But with JobOwner itself in the slot rustc goes through everything it holds
// again for every awaited task call, and checking one costs almost twice as much.
trait DropFailed: Send + Sync {
    fn drop_failed(&self, payload: &Box<dyn Any + Send>);
    fn caught(&self, payload: Payload);
}

enum Slot<S> {
    Away(Theirs),
    Returned(Box<S>),
}

pub struct Leased<S> {
    owner: Owner<S>,
    lease: Option<AktorOnTaskState<S>>,
}

pub type AktorTaskFuture<'a, O> = Pin<Box<dyn Future<Output = O> + Send + 'a>>;

type State = Box<dyn Any + Send>;

pub struct Message {
    operation: AktorOperation,
    job: Arc<dyn Job>,
    finished: bool,
}

pub trait Job: Send + Sync {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        state: &mut dyn Any,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<()>;
    fn close(&self);
}

type Begin<S, I, O> = fn(AktorOnTaskState<S>, I) -> SendFuture<(AktorOnTaskState<S>, O)>;

struct Packet<S, I, O> {
    begin: Begin<S, I, O>,
    call: Mutex<Call<S, I, O>>,
    completion: Completion<O, ()>,
}

// The input goes first when both drop.
struct Call<S, I, O> {
    input: Option<I>,
    running: Running<S, O>,
}

struct Running<S, O>(Option<SendFuture<(AktorOnTaskState<S>, O)>>);

type IntervalRun<S> = Arc<Mutex<Option<Box<dyn hooks::AktorTaskInterval<S> + Send>>>>;

struct IntervalJob<S> {
    run: IntervalRun<S>,
    tick: Mutex<Tick>,
    _due: crate::serve::Due,
}

enum Tick {
    Due,
    Running(AktorTaskFuture<'static, ()>),
    Returning,
}

#[cfg(not(target_family = "wasm"))]
type TaskOwnerFuture = AktorTaskFuture<'static, ()>;
#[cfg(target_family = "wasm")]
type TaskOwnerFuture = crate::message::LocalFuture<'static, ()>;
