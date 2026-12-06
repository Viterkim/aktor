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
    operation::{Operation, hooks::CallHooks},
    queue::HandleInner,
    serve::Clock,
};
use core::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};
use pin_project_lite::pin_project;
use request::Prepared;
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedMutexGuard, oneshot};

pub(crate) struct TaskOwner {
    future: Option<TaskOwnerFuture>,
    kill: AktorKillSwitch,
    kind: crate::AktorExecution,
    name: String,
}

/// Handle to an actor running on an async task.
pub struct AktorTask<S, Role = ()> {
    pub(crate) inner: Arc<HandleInner<Message<S>>>,
    kill: AktorKillSwitch,
    role: PhantomData<fn() -> Role>,
}

/// The state, leased to one call at a time.
pub struct AktorTaskState<S> {
    guard: OwnedMutexGuard<Option<S>>,
}

/// Leased state for a task actor. Exists until Rust stabilizes return type notation so task calls can borrow `&mut S`.
pub struct Leased<S> {
    owner: Arc<Mutex<Option<S>>>,
    lease: Option<AktorTaskState<S>>,
}

pub type AktorTaskFuture<'a, O> = Pin<Box<dyn Future<Output = O> + Send + 'a>>;

pub struct Message<S> {
    operation: Operation,
    job: Pin<Box<dyn Job<S> + Send>>,
}

trait Job<S> {
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Arc<Mutex<Option<S>>>,
        hooks: &mut CallHooks<S>,
        operation: Operation,
    ) -> Poll<Option<AktorTaskState<S>>>;
}

struct Running<'a, S> {
    job: Pin<&'a mut (dyn Job<S> + Send)>,
    state: &'a mut Leased<S>,
    lease: Option<AktorTaskState<S>>,
    waiting: Option<AktorTaskFuture<'static, OwnedMutexGuard<Option<S>>>>,
    hooks: &'a mut CallHooks<S>,
    operation: Operation,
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

struct IntervalJob<S> {
    run: Arc<parking_lot::Mutex<alloc::boxed::Box<dyn hooks::AktorTaskInterval<S> + Send>>>,
    future: Option<AktorTaskFuture<'static, ()>>,
    relock: Option<AktorTaskFuture<'static, OwnedMutexGuard<Option<S>>>>,
    _due: crate::serve::Due,
}

#[cfg(not(target_family = "wasm"))]
type TaskOwnerFuture = AktorTaskFuture<'static, ()>;
#[cfg(target_family = "wasm")]
type TaskOwnerFuture = crate::message::LocalFuture<'static, ()>;
