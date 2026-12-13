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
    operation::{AktorOperation, hooks::CallHooks},
    owner_tasks::JobOwner,
    queue::{
        HandleInner,
        lock::{Mutex, lock},
    },
    serve::Clock,
};
use core::{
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
    pub(crate) inner: Arc<HandleInner<Message<S>>>,
    kill: AktorKillSwitch,
    role: PhantomData<fn() -> Role>,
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

pub struct Message<S>(Pin<Box<Named<dyn Job<S> + Send>>>);

pin_project! {
    struct Named<J: ?Sized> {
        operation: AktorOperation,
        #[pin]
        job: J,
    }
}

trait Job<S> {
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Owner<S>,
        hooks: &mut CallHooks<S>,
        operation: AktorOperation,
    ) -> Poll<AktorTaskState<S>>;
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
