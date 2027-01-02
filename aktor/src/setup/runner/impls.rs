use super::*;
#[cfg(aktor_browser_workers)]
use crate::dispatch::Transport;
use crate::{
    call::{PushRequest, Request, Start, Unsent},
    dispatch::{OnHandle, ReadCall, ReadState, WriteCall, WriteState},
    message::{body::Body, consumed},
    operation::AktorOperation,
    setup::{
        AktorClosing, Exclusive,
        starting::needs::{AktorPlainHandle, check_inside},
    },
};
use core::{
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    task::{Context, Poll},
};
use std::{rc::Rc, sync::Arc};

impl Drop for Lifetime {
    fn drop(&mut self) {
        match self.at_drop {
            #[cfg(not(target_family = "wasm"))]
            AktorAtDrop::Wait => self.kill.close_and_wait(),
            AktorAtDrop::DontWait => self.kill.stop_with(crate::StopCause::Requested),
        }
        self.kill.runner_dropped();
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
    pub(in crate::setup) fn new(kill: AktorKillSwitch, value: T, at_drop: AktorAtDrop) -> Self {
        Self {
            lifetime: Lifetime { kill, at_drop },
            value,
        }
    }

    pub(in crate::setup) fn kill(&self) -> &AktorKillSwitch {
        &self.lifetime.kill
    }

    pub(in crate::setup) fn with_value<U>(self, value: U) -> AktorRunner<U> {
        AktorRunner {
            lifetime: self.lifetime,
            value,
        }
    }

    /// Return a plain handle for the runner's own threads, tasks and actors. Calls return the function's result
    /// without `AktorRunnerEnded`.
    ///
    /// Keep the handle inside the runner! Calling it after the runner closed panics. An actor from another runner
    /// closes this one with an error.
    #[track_caller]
    pub fn inside<H: AktorPlainHandle>(&self, actor: &AktorInRunner<H>) -> H {
        if let Err(foreign) = check_inside(actor, &self.lifetime.kill) {
            self.lifetime.kill.fail(foreign);
        }

        actor.handle.clone()
    }

    /// Doesn't compile on purpose. Through `Deref`, `runner.clone()` would only clone the inner value and that
    /// won't keep the runner alive. Use `(*runner).clone()` for the value or share the runner in an `Arc` or `Rc`.
    #[allow(clippy::should_implement_trait)]
    pub fn clone(&self) -> Self
    where
        Self: Clone,
    {
        Clone::clone(self)
    }

    /// List running work in the runner, even past the shutdown deadline.
    pub fn running(&self) -> Vec<crate::AktorRunning> {
        self.lifetime.kill.running_now()
    }

    /// Ask the current threads and tasks to stop. The runner stays open for more.
    #[cfg(aktor_works)]
    pub fn stop_current(&self) {
        self.lifetime.kill.request_work_stop();
    }

    /// Start closing the runner immediately. Await it for the same report as [`closed`](Self::closed).
    pub fn close_now(&self) -> AktorClosing {
        let closed = self.closed();
        self.lifetime.kill.stop_with(crate::StopCause::Requested);
        closed
    }

    /// Wait without closing the runner. Await this to claim the report with `AktorOnClose::Return`.
    pub fn closed(&self) -> AktorClosing {
        let kill = &self.lifetime.kill;

        AktorClosing {
            owner: kill.clone(),
            future: Exclusive::new(Box::pin(kill.wait_until_closed())),
            waiter: crate::group::failures::RunnerWaiter::new(kill),
        }
    }

    /// Wait for the runner to close. Use `on_close` or [`closed`](Self::closed) for the report.
    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + Send + use<T> {
        self.lifetime.kill.completion()
    }

    /// True when [`closed`](Self::closed) is ready. Calls can return [`AktorRunnerEnded`] during shutdown.
    pub fn is_closed(&self) -> bool {
        self.lifetime.kill.is_closed()
    }
}

#[cfg(aktor_works)]
impl<T> crate::setup::work::AktorOwner for AktorRunner<T> {
    fn owner(&self) -> AktorKillSwitch {
        self.lifetime.kill.clone()
    }
}

impl<H: Clone> Clone for AktorInRunner<H> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
        }
    }
}

#[cfg(aktor_threads)]
impl<S, Role> AktorInRunner<crate::Aktor<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorAtStop,
    ) -> crate::AktorAnswer<O::Value, O::Err>
    where
        O: crate::AktorOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(aktor_tokio)]
impl<S, Role> AktorInRunner<crate::AktorOnTask<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorAtStop,
    ) -> crate::AktorAnswer<O::Value, O::Err>
    where
        O: crate::AktorOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(aktor_browser_local)]
impl<S: 'static, Role> AktorInRunner<crate::local::AktorLocal<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: crate::AktorAtStop,
    ) -> crate::local::AktorLocalAnswer<O::Value, O::Err>
    where
        O: crate::AktorOutput<Form> + 'static,
        O::Err: 'static,
        O::Value: 'static,
    {
        let rules = crate::types::JobRules {
            at_stop: policy,
            if_it_ends: crate::AktorIfItEnds::OwnerGoesOn,
            caller: core::panic::Location::caller(),
        };

        self.handle
            .admit_job(work, rules, crate::local::JobFrom::Runner)
    }
}

impl<H> Target<H> for AktorInRunner<H> {
    fn target(&self) -> &H {
        &self.handle
    }
}
impl<H> Target<H> for AktorRunner<AktorInRunner<H>> {
    fn target(&self) -> &H {
        &self.value.handle
    }
}
impl<H> Target<H> for Arc<AktorRunner<AktorInRunner<H>>> {
    fn target(&self) -> &H {
        &self.value.handle
    }
}
impl<H> Target<H> for Rc<AktorRunner<AktorInRunner<H>>> {
    fn target(&self) -> &H {
        &self.value.handle
    }
}

impl<R: Request> Request for AktorRunnerRequest<R> {
    type Call<T, I> = Unsent<T, I, Self>;
    type Sent = AktorRunnerAnswer<R::Sent>;
    type Body = R::Body;
}
impl<R: Start> Start for AktorRunnerRequest<R> {
    fn start(self) -> Self::Sent {
        AktorRunnerAnswer {
            future: self.0.start(),
            ended: false,
        }
    }

    fn start_polled(self, cx: &Context<'_>) -> Self::Sent {
        AktorRunnerAnswer {
            future: self.0.start_polled(cx),
            ended: false,
        }
    }
}

impl<F: Future> Future for AktorRunnerAnswer<F> {
    type Output = Result<F::Output, AktorRunnerEnded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if *this.ended {
            consumed();
        }

        crate::turn::poll_answer(|| this.future.poll(cx)).map(|value| {
            *this.ended = value.is_none();
            value.ok_or(AktorRunnerEnded)
        })
    }
}

impl<F: PushRequest> AktorRunnerAnswer<F> {
    pub fn push(self) -> AktorRunnerAnswer<F::Reply> {
        AktorRunnerAnswer {
            future: self.future.push(),
            ended: false,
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
        impl<'a, H: 'a, T: Target<H>, S, Role> $state<S, Role, RunnerDispatch<H>> for &'a T
        where
            &'a H: $state<S, Role, OnHandle>,
        {
            type Lease = <&'a H as $state<S, Role, OnHandle>>::Lease;
        }
    };
}
impl<H> crate::dispatch::HandleMode for RunnerDispatch<H> {}

state!(ReadState);
state!(WriteState);

macro_rules! calls {
    ($target:ty) => {
        calls!(@ $target, ReadCall);
        calls!(@ $target, WriteCall);
    };
    (@ $target:ty, $call:ident) => {
        impl<'a, S, I, O, Role, H> $call<S, I, O, Role, RunnerDispatch<H>> for &'a $target
        where
            H: 'a,
            &'a H: $call<S, I, O, Role, OnHandle>,
        {
            type Request<F, Fut> = AktorRunnerRequest<<&'a H as $call<S, I, O, Role, OnHandle>>::Request<F, Fut>>;

            #[inline(always)]
            fn dispatch<F, W, Fut>(self, operation: AktorOperation, function: F, input: I, factory: W) -> Self::Request<F, Fut>
            where
                S: 'static,
                I: 'static,
                O: 'static,
                F: Body<S, I, O>,
                W: FnOnce(Self::Lease, I) -> Fut,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                AktorRunnerRequest($call::dispatch(self.target(), operation, function, input, factory))
            }
        }
    };
}
runner_targets!(calls);

#[cfg(aktor_browser_workers)]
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
#[cfg(aktor_browser_workers)]
runner_targets!(transport);

shows! {
    [T] AktorRunner<T>;
    [H: core::fmt::Debug] AktorInRunner<H> (actor => handle: actor.handle);
    [F] AktorRunnerAnswer<F>;
}
