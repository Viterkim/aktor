macro_rules! runner_targets {
    ($implementation:ident) => {
        $implementation!(AktorRunnerHandle<H>, H);
        $implementation!(AktorRunnerOwner<H>, H: RunnerMember<Calls = AktorRunnerHandle<H>>);
        $implementation!(AktorRunner<H, P>, H: RunnerMember<Calls = AktorRunnerHandle<H>>, P);
    };
}

mod impls;
mod latest;

use super::{
    AktorSetupGroup, AktorStarting, Member,
    group::Launch,
    membership::{Membership, Product, Token},
};
#[cfg(target_family = "wasm")]
use crate::dispatch::Transport;
#[cfg(not(target_family = "wasm"))]
use crate::dispatch::{CallOutput, ReadCall, ReadOpaque, WriteCall, WriteOpaque};
use crate::{
    AktorGroup, AktorKillSwitch, AktorShutdownReport, AktorStartError,
    dispatch::{ReadState, WriteState},
    operation::Operation,
    start_context::GroupCreation,
};
use alloc::{boxed::Box, string::String};
use core::{
    future::{Future, IntoFuture},
    ops::Deref,
    pin::Pin,
    task::{Context, Poll},
};
use er::*;
use std::sync::{Mutex, PoisonError};

/// Returned on calls or `result()` when the runner stopped before answering.
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub struct AktorRunnerEnded;

/// Dropping the runner starts shutdown. Wait for it to close before reusing its resource.
#[must_use]
pub struct AktorRunner<H: RunnerMember, P = ()> {
    owner: AktorRunnerOwner<H>,
    product: Mutex<Option<TakeProduct<P>>>,
}

/// Keeps a runner alive when you only need its calls and close report.
#[must_use]
pub struct AktorRunnerOwner<H: RunnerMember> {
    lifetime: Lifetime,
    calls: H::Calls,
}

type TakeProduct<P> = Box<dyn FnOnce() -> Option<P> + Send>;

/// Owned future returned by [`AktorRunner::result`] that resolves when the runner's work finishes.
#[must_use]
pub struct AktorRunnerResult<P> {
    future: super::AktorThreadFuture<Result<P, AktorRunnerEnded>>,
}

struct Lifetime {
    kill: AktorKillSwitch,
}
impl Drop for Lifetime {
    fn drop(&mut self) {
        self.kill.stop_with(crate::StopCause::Requested);
    }
}

impl<H: RunnerMember, P> Deref for AktorRunner<H, P> {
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
    pub fn close_now(&self) {
        self.lifetime.kill.stop_with(crate::StopCause::Requested);
    }

    pub fn wait_until_closed(&self) -> super::AktorClosed {
        super::AktorClosed {
            future: Box::pin(self.lifetime.kill.wait_until_closed()),
        }
    }
}

impl<H: RunnerMember, P> AktorRunner<H, P> {
    pub fn close_now(&self) {
        self.owner.close_now();
    }

    pub fn wait_until_closed(&self) -> super::AktorClosed {
        self.owner.wait_until_closed()
    }

    /// Discard the product reader. Failed work still appears in the close report.
    pub fn into_owner(self) -> AktorRunnerOwner<H> {
        self.owner
    }

    /// Wait for the runner to close and take what its work returned (panics if called twice).
    pub fn result(&self) -> AktorRunnerResult<P>
    where
        P: 'static,
    {
        // Nothing can panic while the slot is held, a poisoned lock still has the product.
        let taken = self
            .product
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(product) = taken else {
            panic!("the runner's product was already taken by an earlier result()");
        };

        let closed = self.owner.lifetime.kill.wait_until_closed();
        AktorRunnerResult {
            future: Box::pin(async move {
                closed.await;
                product().ok_or(AktorRunnerEnded)
            }),
        }
    }
}

impl Product for () {
    type Output = ();

    fn take(self, _: Token) -> Option<()> {
        Some(())
    }
}

/// A call handle can outlive the owner that stops the runner.
pub struct AktorRunnerHandle<H> {
    handle: H,
}
impl<H: Clone> Clone for AktorRunnerHandle<H> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
        }
    }
}

pub trait RunnerMember: Membership {
    type Actor: RunnerMember<Calls = Self::Calls>;
}

macro_rules! actor {
    ($state:ident, $handle:ty, $($bound:tt)*) => {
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
actor!(S, crate::Aktor<S, Role>, S, Role);
#[cfg(all(feature = "testing", not(target_family = "wasm")))]
actor!(S, crate::testing::Mock<S, Role>, S, Role);
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
actor!(S, crate::AktorTask<S, Role>, S, Role);
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
actor!(C, crate::worker::Worker<C>, C: crate::AktorWorkerContract);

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
    ($($ty:ident $index:tt $value:ident),+) => {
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

        // A member that never finished leaves the tuple incomplete, the close report says why.
        impl<$($ty: Product),+> Product for ($($ty,)+) {
            type Output = ($($ty::Output,)+);

            fn take(self, _: Token) -> Option<Self::Output> {
                $(let $value = self.$index.take(Token);)+

                Some(($($value?,)+))
            }
        }
    };
}

members!(A 0 a, B 1 b);
members!(A 0 a, B 1 b, C 2 c);
members!(A 0 a, B 1 b, C 2 c, D 3 d);
members!(A 0 a, B 1 b, C 2 c, D 3 d, E 4 e);
members!(A 0 a, B 1 b, C 2 c, D 3 d, E 4 e, F 5 f);
members!(A 0 a, B 1 b, C 2 c, D 3 d, E 4 e, F 5 f, G 6 g);
members!(A 0 a, B 1 b, C 2 c, D 3 d, E 4 e, F 5 f, G 6 g, J 7 j);

/// The app or a main handle that can host a runner.
pub trait AktorApp: crate::start_context::Application {}
impl<T: crate::start_context::Application> AktorApp for T {}

/// Actor setups that can run with [`aktor_run`].
/// Tag one with [`AktorRole`](crate::AktorRole) if two earlier members share a handle type.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot start as a runner",
    label = "expected a runner actor setup or a tuple of runner actor setups",
    note = "Every member must be a runner actor setup. A start can only take handles from members listed before it."
)]
pub trait AktorRunnerActors<Path>:
    Member<Inputs = (), Group = AktorGroup, Handles: RunnerMember> + Launch<Path>
{
}
#[diagnostic::do_not_recommend]
impl<A, Path> AktorRunnerActors<Path> for A where
    A: Member<Inputs = (), Group = AktorGroup, Handles: RunnerMember> + Launch<Path>
{
}

/// Configuration passed to [`aktor_run`].
pub struct AktorRunnerSetup<A, F: FnOnce(AktorShutdownReport) -> O, O = ()> {
    pub actors: A,
    pub on_close: F,
    pub grace: core::time::Duration,
}

type Running<H, O, E> = Result<
    (
        AktorRunner<<H as RunnerMember>::Actor, <<H as Membership>::Product as Product>::Output>,
        O,
    ),
    (AktorStartError<E>, String),
>;

/// The startup of a runner launched by [`aktor_run`].
#[must_use]
pub struct AktorRunnerStarting<S: Member<Group = AktorGroup>> {
    start: AktorStarting<S>,
    kill: AktorKillSwitch,
}

/// Launch the runner. Await it to get the initialized handles and their opened values.
pub fn aktor_run<A: AktorApp + ?Sized, S, F, O, SM, Path>(
    app: &A,
    setup: AktorRunnerSetup<S, F, O>,
) -> AktorRunnerStarting<S>
where
    S: AktorRunnerActors<Path>,
    F: FnOnce(AktorShutdownReport) -> O + 'static,
    AktorGroup: super::shutdown::AktorShutdown<F, O, SM>,
{
    let parent = app.application(crate::start_context::GroupCreation);
    let group = AktorGroup::create(
        GroupCreation,
        #[cfg(not(target_family = "wasm"))]
        crate::AktorGrace {
            duration: setup.grace,
            stuck: crate::AktorGroupStuck::KeepRunning,
        },
        #[cfg(target_family = "wasm")]
        setup.grace,
    );
    let kill = group.killswitch();
    let start = super::impls::start_group::<Path, _, _, _, _>(
        group,
        setup.actors,
        setup.on_close,
        |group| GroupCreation::attach_runner(group, &parent),
    );

    AktorRunnerStarting { start, kill }
}

#[doc(hidden)]
pub struct RunnerDispatch<H>(core::marker::PhantomData<H>);

trait Target<H> {
    fn target(&self) -> &H;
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
impl<H: RunnerMember<Calls = AktorRunnerHandle<H>>, P> Target<H> for AktorRunner<H, P> {
    fn target(&self) -> &H {
        self.owner.target()
    }
}

pub struct Request<R>(R);

pin_project_lite::pin_project! {
    pub struct Answer<F> {
        #[pin]
        future: F,
    }
}

impl<R: IntoFuture> IntoFuture for Request<R> {
    type Output = Result<R::Output, AktorRunnerEnded>;
    type IntoFuture = Answer<R::IntoFuture>;

    fn into_future(self) -> Self::IntoFuture {
        Answer {
            future: self.0.into_future(),
        }
    }
}

impl<F: Future> Future for Answer<F> {
    type Output = Result<F::Output, AktorRunnerEnded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        crate::turn::poll_answer(|| self.project().future.poll(cx))
            .map(|value| value.ok_or(AktorRunnerEnded))
    }
}

fn timed<F>(future: F, duration: core::time::Duration) -> crate::AktorTimeout<F> {
    #[cfg(not(target_family = "wasm"))]
    return crate::AktorTimeout::queued(future, duration);
    #[cfg(target_family = "wasm")]
    crate::AktorTimeout::browser(future, duration)
}

impl<R: crate::call::TimeoutRequest + IntoFuture> crate::call::TimeoutRequest for Request<R> {
    type Timed = crate::AktorTimeout<Answer<R::IntoFuture>>;

    fn timeout(self, duration: core::time::Duration) -> Self::Timed {
        timed(self.into_future(), duration)
    }
}

impl<F> Answer<F> {
    pub fn timeout(&mut self, duration: core::time::Duration) -> crate::AktorTimeout<&mut Self> {
        timed(self, duration)
    }
}

impl<R: crate::call::CastRequest> crate::call::CastRequest for Request<R> {
    type Output = Result<R::Output, AktorRunnerEnded>;
    type Cast = Answer<R::Cast>;

    fn cast(self) -> Self::Cast {
        Answer {
            future: self.0.cast(),
        }
    }
}

pin_project_lite::pin_project! {
    pub struct Sending<F> {
        #[pin]
        admission: Answer<F>,
    }
}

impl<F: Future<Output: Future>> Future for Sending<F> {
    type Output = Result<Answer<F::Output>, AktorRunnerEnded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project()
            .admission
            .poll(cx)
            .map(|result| result.map(|future| Answer { future }))
    }
}

impl<R: crate::call::SendRequest<Send: Future<Output: Future>>> crate::call::SendRequest
    for Request<R>
{
    type Send = Sending<R::Send>;

    fn send(self) -> Self::Send {
        Sending {
            admission: Answer {
                future: self.0.send(),
            },
        }
    }
}

macro_rules! dispatch {
    ($state:ident, $call:ident, $opaque:ident, $($mutable:tt)?) => {
        impl<'a, H: 'a, T: Target<H>, S: 'static, Role> $state<S, Role, RunnerDispatch<H>> for &'a T
        where
            &'a H: $state<S, Role>,
        {
            type Lease = <&'a H as $state<S, Role>>::Lease;
        }

        #[cfg(not(target_family = "wasm"))]
        impl<'a, H: 'a, T: Target<H>, S: 'static, I, O: 'static, Role>
            $call<S, I, O, Role, RunnerDispatch<H>> for &'a T
        where
            &'a H: $call<S, I, O, Role>,
        {
            type Request<Fut> = Request<<&'a H as $call<S, I, O, Role>>::Request<Fut>>;

            fn dispatch<F, Fut>(self, operation: Operation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                Request($call::dispatch(self.target(), operation, function, input, factory))
            }
        }

        #[cfg(not(target_family = "wasm"))]
        impl<'a, H: 'a, T: Target<H>, S: 'static, I, Role>
            $opaque<S, I, Role, RunnerDispatch<H>> for &'a T
        where
            &'a H: $opaque<S, I, Role>,
        {
            type Output<Fut: Future> = Request<<&'a H as $opaque<S, I, Role>>::Output<Fut>>
            where
                Fut::Output: CallOutput;

            fn dispatch<F, Fut, O>(self, operation: Operation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Output<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                O: 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                Request($opaque::dispatch(self.target(), operation, function, input, factory))
            }
        }
    };
}
dispatch!(ReadState, ReadCall, ReadOpaque,);
dispatch!(WriteState, WriteCall, WriteOpaque, mut);

#[cfg(target_family = "wasm")]
macro_rules! transport {
    ($target:ty, $($generics:tt)*) => {
        impl<'a, S, I, O, R, C, $($generics)*> Transport<S, I, O, R, C> for &'a $target
        where
            &'a H: Transport<S, I, O, R, C>,
        {
            type Request = Request<<&'a H as Transport<S, I, O, R, C>>::Request>;

            fn request(self, operation: Operation, input: I) -> Self::Request {
                Request(Transport::request(self.target(), operation, input))
            }
        }
    };
}
#[cfg(target_family = "wasm")]
runner_targets!(transport);
