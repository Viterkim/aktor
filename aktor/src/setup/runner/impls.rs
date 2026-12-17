use super::*;
#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
use crate::dispatch::Transport;
use crate::{
    dispatch::{CallOutput, ReadCall, ReadOpaque, ReadState, WriteCall, WriteOpaque, WriteState},
    message::consumed,
    operation::AktorOperation,
    request::PushRequest,
    setup::{AktorClosed, Exclusive, impls::poll_launch, membership::Token},
};
use core::{
    future::{Future, IntoFuture},
    ops::Deref,
    pin::Pin,
    task::{Context, Poll},
};
use std::{rc::Rc, sync::Arc};

impl Drop for Lifetime {
    fn drop(&mut self) {
        self.kill.stop_with(crate::StopCause::Requested);
    }
}

impl<H: RunnerMember, P, E> Deref for AktorRunner<H, P, E> {
    type Target = H::Calls;

    fn deref(&self) -> &H::Calls {
        &self.owner.calls
    }
}
impl<H: RunnerMember> Deref for AktorRunnerOwner<H> {
    type Target = H::Calls;

    fn deref(&self) -> &H::Calls {
        &self.calls
    }
}

impl<H: RunnerMember> AktorRunnerOwner<H> {
    /// Doesn't compile. Through `Deref` this would clone the call handle, which doesn't keep
    /// the runner alive. Write `(*owner).clone()` for a handle or share the owner in `Arc` or `Rc`.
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

impl<H: RunnerMember, P, E> AktorRunner<H, P, E> {
    /// Doesn't compile. Through `Deref` this would clone the call handle, which doesn't keep
    /// the runner alive. Write `(*runner).clone()` for a handle or share the runner in `Arc` or `Rc`.
    #[allow(clippy::should_implement_trait)]
    pub fn clone(&self) -> Self
    where
        Self: Clone,
    {
        Clone::clone(self)
    }

    pub fn close_now(&self) -> AktorClosed {
        self.owner.close_now()
    }

    pub fn wait_until_closed(&self) -> AktorClosed {
        self.owner.wait_until_closed()
    }

    pub fn into_owner(self) -> AktorRunnerOwner<H> {
        self.owner
    }

    /// You get the work's output when the runner closes. Calling `result()` again panics
    /// unless you dropped the previous future before it finished.
    #[track_caller]
    pub fn result(&self) -> AktorRunnerResult<P, E>
    where
        P: 'static,
        E: 'static,
    {
        let taken = lock(&self.product).take();
        let Some(product) = taken else {
            panic!("the runner's product was already taken by an earlier result()");
        };

        let closed = self.owner.lifetime.kill.wait_until_closed();
        let mut taken = Taken {
            product: Some(product),
            slot: self.product.clone(),
        };

        AktorRunnerResult {
            future: Exclusive::new(Box::pin(async move {
                let report = closed.await;
                let product = taken.product.take().unwrap_or_else(|| consumed());

                let error = match product() {
                    Ok(Some(value)) => return Ok(value),
                    Ok(None) => AktorRunnerError::Ended,
                    Err(error) => AktorRunnerError::Application(error),
                };

                Err((error, report.to_string()))
            })),
        }
    }
}

impl<P, E> Drop for Taken<P, E> {
    fn drop(&mut self) {
        if let Some(product) = self.product.take() {
            *lock(&self.slot) = Some(product);
        }
    }
}

impl<H: Clone> Clone for AktorRunnerHandle<H> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
        }
    }
}

impl<P, E> Future for AktorRunnerResult<P, E> {
    type Output = WorkResult<P, E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.future).poll(cx)
    }
}

impl<S: Member<Group = AktorGroup, Handles: RunnerMember>> Future for AktorRunnerStarting<S> {
    type Output = Running<S::Handles, S::Opened, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (handles, opened) = core::task::ready!(poll_launch(&mut this.start, cx))?;
        let (calls, product) = handles.member(Token);

        Poll::Ready(Ok((
            AktorRunner {
                product: Arc::new(Mutex::new(Some(Box::new(move || product.take(Token))))),
                owner: AktorRunnerOwner {
                    calls,
                    lifetime: Lifetime {
                        kill: this.kill.clone(),
                    },
                },
            },
            opened,
        )))
    }
}

#[cfg(not(target_family = "wasm"))]
impl<S, Role> AktorRunnerHandle<crate::Aktor<S, Role>> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, O::Error>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Error: Send + 'static,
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
    ) -> crate::AktorOwnerTask<O::Value, O::Error>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Error: Send + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Runner)
    }
}

#[cfg(aktor_browser_local)]
impl<S: 'static, Role>
    AktorRunnerHandle<crate::local::AktorLocal<S, Role, crate::local::clock::Browser>>
{
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + 'static,
        policy: crate::AktorJob,
    ) -> crate::local::AktorLocalJob<O::Value, O::Error>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Error: 'static,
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

impl Product for () {
    type Output = ();
    type Error = Infallible;

    fn take(self, _: Token) -> Result<Option<()>, Infallible> {
        Ok(Some(()))
    }
}

macro_rules! actor {
    ($handle:ty, $($bound:tt)*) => {
        impl<$($bound)*> RunnerMember for $handle {
            type Actor = Self;
        }
        impl<$($bound)*> Membership for $handle {
            type Calls = AktorRunnerHandle<Self>;
            type Product = ();

            fn member(self, _: Token) -> (Self::Calls, ()) {
                (AktorRunnerHandle { handle: self }, ())
            }
        }
    };
}

#[cfg(not(target_family = "wasm"))]
actor!(crate::Aktor<S, Role>, S, Role);
#[cfg(all(feature = "testing", not(target_family = "wasm")))]
actor!(crate::testing::Mock<S, Role>, S, Role);
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
actor!(crate::AktorTask<S, Role>, S, Role);
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
actor!(crate::worker::AktorWorker<C>, C: crate::AktorWorkerContract);
#[cfg(aktor_browser_local)]
actor!(
    crate::local::AktorLocal<S, Role, crate::local::clock::Browser>,
    S: 'static, Role
);

impl RunnerMember for () {
    type Actor = ();
}
impl Membership for () {
    type Calls = ();
    type Product = ();

    fn member(self, _: Token) -> ((), ()) {
        ((), ())
    }
}

macro_rules! members {
    ($($ty:ident $index:tt $value:ident $case:ident),+) => {
        impl<$($ty: RunnerMember),+> RunnerMember for ($($ty,)+) {
            type Actor = ($($ty::Actor,)+);
        }
        impl<$($ty: RunnerMember),+> Membership for ($($ty,)+) {
            type Calls = ($($ty::Calls,)+);
            type Product = ($($ty::Product,)+);

            fn member(self, _: Token) -> (Self::Calls, Self::Product) {
                $(let $value = self.$index.member(Token);)+
                (($($value.0,)+), ($($value.1,)+))
            }
        }

        impl<$($ty: Product),+> Product for ($($ty,)+) {
            type Output = ($($ty::Output,)+);
            type Error = AktorBranch<$($ty::Error),+>;

            fn take(self, _: Token) -> Result<Option<Self::Output>, Self::Error> {
                // A stopped sibling mustn't hide the error that stopped it.
                $(let $value = match self.$index.take(Token) {
                    Ok(value) => value,
                    Err(error) => return Err(AktorBranch::$case(error)),
                };)+

                Ok(match ($($value,)+) {
                    ($(Some($value),)+) => Some(($($value,)+)),
                    _ => None,
                })
            }
        }
    };
}

members!(A 0 a First);
members!(A 0 a First, B 1 b Second);
members!(A 0 a First, B 1 b Second, C 2 c Third);
members!(A 0 a First, B 1 b Second, C 2 c Third, D 3 d Fourth);
members!(A 0 a First, B 1 b Second, C 2 c Third, D 3 d Fourth, E 4 e Fifth);
members!(A 0 a First, B 1 b Second, C 2 c Third, D 3 d Fourth, E 4 e Fifth, F 5 f Sixth);
members!(A 0 a First, B 1 b Second, C 2 c Third, D 3 d Fourth, E 4 e Fifth, F 5 f Sixth, G 6 g Seventh);
members!(A 0 a First, B 1 b Second, C 2 c Third, D 3 d Fourth, E 4 e Fifth, F 5 f Sixth, G 6 g Seventh, J 7 j Eighth);

impl<T: crate::start_context::Application> AktorApp for T {}

#[diagnostic::do_not_recommend]
impl<A, Path> AktorRunnerActors<Path> for A where
    A: Member<Inputs = (), Group = AktorGroup, Handles: RunnerMember> + Launch<Path>
{
}

impl<H> Target<H> for AktorRunnerHandle<H> {
    fn target(&self) -> &H {
        &self.handle
    }
}
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>> Target<H> for AktorRunnerOwner<H> {
    fn target(&self) -> &H {
        &self.calls.handle
    }
}
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>, P, E> Target<H> for AktorRunner<H, P, E> {
    fn target(&self) -> &H {
        self.owner.target()
    }
}
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>> Target<H> for Arc<AktorRunnerOwner<H>> {
    fn target(&self) -> &H {
        self.as_ref().target()
    }
}
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>, P, E> Target<H> for Arc<AktorRunner<H, P, E>> {
    fn target(&self) -> &H {
        self.owner.target()
    }
}
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>> Target<H> for Rc<AktorRunnerOwner<H>> {
    fn target(&self) -> &H {
        self.as_ref().target()
    }
}
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>, P, E> Target<H> for Rc<AktorRunner<H, P, E>> {
    fn target(&self) -> &H {
        self.owner.target()
    }
}

impl<R: IntoFuture> IntoFuture for AktorRunnerRequest<R> {
    type Output = Result<R::Output, AktorRunnerEnded>;
    type IntoFuture = AktorRunnerAnswer<R::IntoFuture>;

    fn into_future(self) -> Self::IntoFuture {
        AktorRunnerAnswer {
            future: Some(self.0.into_future()),
        }
    }
}

impl<F: Future> Future for AktorRunnerAnswer<F> {
    type Output = Result<F::Output, AktorRunnerEnded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(future) = self.project().future.as_pin_mut() else {
            return Poll::Ready(Err(AktorRunnerEnded));
        };
        crate::turn::poll_answer(|| future.poll(cx)).map(|value| value.ok_or(AktorRunnerEnded))
    }
}

fn timed<F>(future: F, duration: core::time::Duration) -> crate::AktorTimeout<F> {
    #[cfg(not(target_family = "wasm"))]
    return crate::AktorTimeout::queued(future, duration);
    #[cfg(target_family = "wasm")]
    crate::AktorTimeout::browser(future, duration)
}

impl<R> crate::call::TimeoutRequest for AktorRunnerRequest<R>
where
    R: crate::call::TimeoutRequest + IntoFuture,
{
    type Timed = crate::AktorTimeout<AktorRunnerAnswer<R::IntoFuture>>;

    fn timeout(self, duration: core::time::Duration) -> Self::Timed {
        timed(self.into_future(), duration)
    }
}

impl<F> AktorRunnerAnswer<F> {
    pub fn timeout(&mut self, duration: core::time::Duration) -> crate::AktorTimeout<&mut Self> {
        timed(self, duration)
    }
}
impl<F: PushRequest> AktorRunnerAnswer<F> {
    pub fn push(self) -> AktorRunnerAnswer<F::Reply> {
        AktorRunnerAnswer {
            future: self.future.map(PushRequest::push),
        }
    }
}
impl<F: PushRequest> PushRequest for AktorRunnerAnswer<F> {
    type Reply = AktorRunnerAnswer<F::Reply>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}

impl<R: crate::call::CastRequest> crate::call::CastRequest for AktorRunnerRequest<R> {
    type Output = Result<R::Output, AktorRunnerEnded>;
    type Cast = AktorRunnerAnswer<R::Cast>;

    fn cast(self) -> Self::Cast {
        AktorRunnerAnswer {
            future: Some(self.0.cast()),
        }
    }
}

impl<F: Future> Future for AktorRunnerSending<F> {
    type Output = AktorRunnerAnswer<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project()
            .admission
            .poll(cx)
            .map(|admitted| AktorRunnerAnswer {
                future: admitted.ok(),
            })
    }
}

impl<R: crate::call::SendRequest> crate::call::SendRequest for AktorRunnerRequest<R> {
    type Send = AktorRunnerSending<R::Send>;

    fn send(self) -> Self::Send {
        AktorRunnerSending {
            admission: AktorRunnerAnswer {
                future: Some(self.0.send()),
            },
        }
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
    ($target:ty, $($generics:tt)*) => {
        calls!(@ $target, ReadCall, ReadOpaque, [$($generics)*],);
        calls!(@ $target, WriteCall, WriteOpaque, [$($generics)*], mut);
    };
    (@ $target:ty, $call:ident, $opaque:ident, [$($generics:tt)*], $($mutable:tt)?) => {
        impl<'a, S: 'static, I, O: 'static, Role, $($generics)*>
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

        impl<'a, S: 'static, I, Role, $($generics)*>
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
    ($target:ty, $($generics:tt)*) => {
        impl<'a, S, I, O, R, C, $($generics)*> Transport<S, I, O, R, C> for &'a $target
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
