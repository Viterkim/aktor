use super::*;
#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
use crate::dispatch::Transport;
use crate::{
    call::PushRequest,
    dispatch::{CallOutput, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState},
    operation::AktorOperation,
    setup::{AktorClosed, Exclusive},
};
use core::{
    future::{Future, IntoFuture},
    ops::{Deref, DerefMut},
    pin::Pin,
    task::{Context, Poll},
};
use std::{rc::Rc, sync::Arc};

impl Drop for Lifetime {
    fn drop(&mut self) {
        self.kill.stop_with(crate::StopCause::Requested);
    }
}

impl<T> Deref for AktorRunner<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}
impl<T> DerefMut for AktorRunner<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<T> AktorRunner<T> {
    pub(in crate::setup) fn new(kill: AktorKillSwitch, value: T) -> Self {
        Self {
            lifetime: Lifetime { kill },
            value,
        }
    }

    /// Doesn't compile. Through `Deref` this would clone what's inside, which doesn't keep
    /// the runner alive. Write `(*runner).clone()` for that or share the runner in `Arc` or `Rc`.
    #[allow(clippy::should_implement_trait)]
    pub fn clone(&self) -> Self
    where
        Self: Clone,
    {
        Clone::clone(self)
    }

    pub fn close_now(&self) -> AktorClosed {
        self.lifetime.kill.stop_with(crate::StopCause::Requested);
        self.wait_until_closed()
    }

    pub fn wait_until_closed(&self) -> AktorClosed {
        AktorClosed {
            future: Exclusive::new(Box::pin(self.lifetime.kill.wait_until_closed())),
        }
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl<T: 'static, E: 'static> AktorWorkHandle<T, E> {
    pub(in crate::setup) fn new(
        kill: AktorKillSwitch,
        slot: super::super::work::Slot<T, E>,
    ) -> Self {
        Self {
            kill,
            product: Arc::new(Mutex::new(Some(slot))),
        }
    }

    /// You get the work's output when the runner closes. Calling `result()` again panics
    /// unless you dropped the previous future before it finished.
    #[track_caller]
    pub fn result(&self) -> AktorRunnerResult<T, E>
    where
        T: crate::setup::group::SharedSend,
        E: crate::setup::group::SharedSend,
    {
        let taken = lock(&self.product).take();
        let Some(slot) = taken else {
            panic!("the work's output was already taken by an earlier result()");
        };

        let closed = self.kill.wait_until_closed();
        let mut taken = Taken {
            slot: Some(slot),
            product: self.product.clone(),
        };

        AktorRunnerResult {
            future: Exclusive::new(Box::pin(async move {
                let report = closed.await;
                let output = taken.slot.take().and_then(|slot| lock(&slot).take());

                let error = match output {
                    Some(Ok(value)) => return Ok(value),
                    Some(Err(error)) => AktorRunnerError::Application(error),
                    None => AktorRunnerError::Ended,
                };

                Err((error, report.to_string()))
            })),
        }
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl<T, E> Drop for Taken<T, E> {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            *lock(&self.product) = Some(slot);
        }
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl<T, E> Future for AktorRunnerResult<T, E> {
    type Output = WorkResult<T, E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.future).poll(cx)
    }
}

impl<H: Clone> Clone for AktorRunnerHandle<H> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
        }
    }
}

#[cfg(not(target_family = "wasm"))]
impl<S, Role> AktorRunnerHandle<crate::Aktor<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, O::Err>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
impl<S, Role> AktorRunnerHandle<crate::AktorTask<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, O::Err>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(aktor_browser_local)]
impl<S: 'static, Role> AktorRunnerHandle<crate::local::AktorLocal<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: crate::AktorJob,
    ) -> crate::local::AktorLocalJob<O::Value, O::Err>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Err: 'static,
        O::Value: 'static,
    {
        self.handle.admit_job(
            work,
            policy,
            core::panic::Location::caller(),
            crate::local::JobFrom::Runner,
        )
    }
}

impl<T: crate::start_context::Application> AktorApp for T {}

impl<H> Target<H> for AktorRunnerHandle<H> {
    fn target(&self) -> &H {
        &self.handle
    }
}
impl<H> Target<H> for AktorRunner<AktorRunnerHandle<H>> {
    fn target(&self) -> &H {
        &self.value.handle
    }
}
impl<H> Target<H> for Arc<AktorRunner<AktorRunnerHandle<H>>> {
    fn target(&self) -> &H {
        &self.value.handle
    }
}
impl<H> Target<H> for Rc<AktorRunner<AktorRunnerHandle<H>>> {
    fn target(&self) -> &H {
        &self.value.handle
    }
}

impl<R: IntoFuture> IntoFuture for AktorRunnerRequest<R> {
    type Output = Result<R::Output, AktorRunnerEnded>;
    type IntoFuture = AktorRunnerAnswer<R::IntoFuture>;

    fn into_future(self) -> Self::IntoFuture {
        AktorRunnerAnswer {
            future: self.0.into_future(),
        }
    }
}

impl<F: Future> Future for AktorRunnerAnswer<F> {
    type Output = Result<F::Output, AktorRunnerEnded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = self.project().future;
        crate::turn::poll_answer(|| future.poll(cx)).map(|value| value.ok_or(AktorRunnerEnded))
    }
}

impl<F: PushRequest> AktorRunnerAnswer<F> {
    pub fn push(self) -> AktorRunnerAnswer<F::Reply> {
        AktorRunnerAnswer {
            future: self.future.push(),
        }
    }
}
impl<F: PushRequest> PushRequest for AktorRunnerAnswer<F> {
    type Reply = AktorRunnerAnswer<F::Reply>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}

macro_rules! state {
    ($state:ident) => {
        impl<'a, H: 'a, T: Target<H>, S: 'static, Role> $state<S, Role, RunnerDispatch<H>> for &'a T
        where
            &'a H: $state<S, Role>,
        {
            type Lease = <&'a H as $state<S, Role>>::Lease;
        }
    };
}
state!(ReadState);
state!(WriteState);

// Concrete impl headers avoid overlapping with the browser worker transport impl.
macro_rules! calls {
    ($target:ty) => {
        calls!(@ $target, ReadCall, ReadOpaque,);
        calls!(@ $target, WriteCall, WriteOpaque, mut);
    };
    (@ $target:ty, $call:ident, $opaque:ident, $($mutable:tt)?) => {
        impl<'a, S: 'static, I, O: 'static, Role, H>
            $call<S, I, O, Role, RunnerDispatch<H>> for &'a $target
        where
            H: 'a,
            &'a H: $call<S, I, O, Role>,
        {
            type Request<Fut> = AktorRunnerRequest<<&'a H as $call<S, I, O, Role>>::Request<Fut>>;

            fn dispatch<F, Fut>(self, operation: AktorOperation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                AktorRunnerRequest($call::dispatch(self.target(), operation, function, input, factory))
            }
        }

        impl<'a, S: 'static, I, Role, H>
            $opaque<S, I, Role, RunnerDispatch<H>> for &'a $target
        where
            H: 'a,
            &'a H: $opaque<S, I, Role>,
        {
            type Output<Fut: Future> = AktorRunnerRequest<<&'a H as $opaque<S, I, Role>>::Output<Fut>>
            where
                Fut::Output: CallOutput;

            fn dispatch<F, Fut, O>(self, operation: AktorOperation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Output<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                O: 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                AktorRunnerRequest($opaque::dispatch(self.target(), operation, function, input, factory))
            }
        }
    };
}
runner_targets!(calls);

#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
macro_rules! transport {
    ($target:ty) => {
        impl<'a, S, I, O, R, C, H> Transport<S, I, O, R, C> for &'a $target
        where
            &'a H: Transport<S, I, O, R, C>,
        {
            type Request = AktorRunnerRequest<<&'a H as Transport<S, I, O, R, C>>::Request>;

            fn request(self, operation: AktorOperation, input: I) -> Self::Request {
                AktorRunnerRequest(Transport::request(self.target(), operation, input))
            }
        }
    };
}
#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
runner_targets!(transport);
