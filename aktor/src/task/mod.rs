pub mod hooks;

mod dispatch;
mod impls;
mod latest;
mod launch;
mod request;

#[cfg(test)]
mod tests;

pub use latest::{AktorTaskLatest, AktorTaskResults};
pub(crate) use launch::ready;
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub(crate) use launch::start_sync;
#[cfg(feature = "bevy")]
pub(crate) use launch::start_sync_on;
pub use request::{AktorTaskCast, AktorTaskReply, AktorTaskRequest, AktorTaskSend};

use crate::{
    AktorKillSwitch,
    lock::{Mutex, lock},
    operation::{AktorOperation, hooks::CallHooks},
    owner_tasks::JobOwner,
    queue::HandleInner,
    serve::Clock,
};
use core::{
    any::Any,
    future::{Future, poll_fn},
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll, Waker, ready},
};
use pin_project_lite::pin_project;
use request::Prepared;
use std::sync::Arc;
use tokio::sync::oneshot;

pub(crate) struct TaskOwner {
    future: Option<TaskOwnerFuture>,
    kill: AktorKillSwitch,
    kind: crate::AktorExecution,
    name: String,
}

pub struct AktorTask<S, Role = ()> {
    pub(crate) inner: Arc<HandleInner<Message>>,
    kill: AktorKillSwitch,
    role: PhantomData<fn(S) -> (S, Role)>,
}

pub struct AktorTaskState<S> {
    // Moving S inline would put the whole actor in every queued future.
    value: Option<Box<S>>,
    owner: Owner<S>,
}

type Owner<S> = Arc<ReturnSlot<S>>;

struct ReturnSlot<S> {
    slot: Mutex<Slot<S>>,
    job_owner: Arc<JobOwner>,
    // Shutdown waits until Drop has reported any panic from the state.
    _released: oneshot::Receiver<()>,
}

enum Slot<S> {
    Away(Option<Waker>),
    Returned(Box<S>),
}

pub struct Leased<S> {
    owner: Owner<S>,
    lease: Option<AktorTaskState<S>>,
}

pub type AktorTaskFuture<'a, O> = Pin<Box<dyn Future<Output = O> + Send + 'a>>;

type State = Box<dyn Any + Send>;

pub struct Message(Pin<Box<Named<dyn Run + Send>>>);

pin_project! {
    struct Named<J: ?Sized> {
        operation: AktorOperation,
        #[pin]
        job: J,
    }
}

trait Run {
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: &mut dyn Any,
        first: &mut bool,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<()>;
}

trait Job {
    type State: Send + 'static;

    fn poll_job(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<Self::State>>,
        owner: &Owner<Self::State>,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<AktorTaskState<Self::State>>;
}

pin_project! {
    #[project = CallProj]
    struct Call<S, I, O, Fut> {
        factory: fn(AktorTaskState<S>, I) -> Fut,
        reply: Option<oneshot::Sender<O>>,
        #[pin]
        state: CallState<I, Fut>,
    }
}

pin_project! {
    #[project = CallStateProj]
    #[project_replace = CallStateOwn]
    enum CallState<I, Fut> {
        Queued { input: I },
        Running { #[pin] future: Fut },
        Done,
    }
}

type IntervalRun<S> = Arc<Mutex<Option<Box<dyn hooks::AktorTaskInterval<S> + Send>>>>;

struct IntervalJob<S> {
    run: IntervalRun<S>,
    future: Option<AktorTaskFuture<'static, ()>>,
    _due: crate::serve::Due,
}

#[cfg(not(target_family = "wasm"))]
type TaskOwnerFuture = AktorTaskFuture<'static, ()>;
#[cfg(target_family = "wasm")]
type TaskOwnerFuture = crate::message::LocalFuture<'static, ()>;
