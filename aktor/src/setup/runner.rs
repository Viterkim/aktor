macro_rules! runner_targets {
    ($implementation:ident) => {
        $implementation!(AktorRunnerHandle<H>, H);
        $implementation!(AktorRunnerOwner<H>, H: RunnerMember<Calls = AktorRunnerHandle<H>>);
        $implementation!(AktorRunner<H, P>, H: RunnerMember<Calls = AktorRunnerHandle<H>>, P);
    };
}

mod impls;
#[cfg(any(
    aktor_dedicated,
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
mod latest;

use super::{
    AktorSetupGroup, AktorStarting, Member,
    group::Launch,
    membership::{Membership, Product, Token},
};
#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
use crate::dispatch::Transport;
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

#[cfg(not(target_family = "wasm"))]
type TakeProduct<P> = Box<dyn FnOnce() -> Option<P> + Send>;
#[cfg(not(target_family = "wasm"))]
type Waiting<T> = super::AktorThreadFuture<T>;

// A page runner stays on its thread, what it hands back can hold `JsValue`s.
#[cfg(target_family = "wasm")]
type TakeProduct<P> = Box<dyn FnOnce() -> Option<P>>;
#[cfg(target_family = "wasm")]
type Waiting<T> = Pin<Box<dyn Future<Output = T>>>;

/// Owned future returned by [`AktorRunner::result`] that resolves when the runner's work finishes.
#[must_use]
pub struct AktorRunnerResult<P> {
    future: super::Exclusive<Waiting<Result<P, AktorRunnerEnded>>>,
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
    /// Starts closing now and returns the wait for the runner's report.
    pub fn close_now(&self) -> super::AktorClosed {
        self.lifetime.kill.stop_with(crate::StopCause::Requested);
        self.wait_until_closed()
    }

    pub fn wait_until_closed(&self) -> super::AktorClosed {
        super::AktorClosed {
            future: super::Exclusive::new(Box::pin(self.lifetime.kill.wait_until_closed())),
        }
    }
}

impl<H: RunnerMember, P> AktorRunner<H, P> {
    /// Starts closing now and returns the wait for the runner's report.
    pub fn close_now(&self) -> super::AktorClosed {
        self.owner.close_now()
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
            future: super::Exclusive::new(Box::pin(async move {
                closed.await;
                product().ok_or(AktorRunnerEnded)
            })),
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
actor!(crate::worker::Worker<C>, C: crate::AktorWorkerContract);
#[cfg(aktor_browser_local)]
actor!(
    crate::local::Handle<S, Role, crate::local::clock::Browser>,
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
    /// How long each member gets to finish calls, jobs and `end`, like main's.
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
            process: crate::AktorProcess::KeepRunning,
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
    /// A runner call's answer. `None` is a send that found the runner already closed.
    pub struct Answer<F> {
        #[pin]
        future: Option<F>,
    }
}

impl<R: IntoFuture> IntoFuture for Request<R> {
    type Output = Result<R::Output, AktorRunnerEnded>;
    type IntoFuture = Answer<R::IntoFuture>;

    fn into_future(self) -> Self::IntoFuture {
        Answer {
            future: Some(self.0.into_future()),
        }
    }
}

// A call into a member that's gone never answers, the turn sees it waiting on a dead call.
impl<F: Future> Future for Answer<F> {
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

impl<R> crate::call::TimeoutRequest for Request<R>
where
    R: crate::call::TimeoutRequest + IntoFuture,
{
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
            future: Some(self.0.cast()),
        }
    }
}

pin_project_lite::pin_project! {
    pub struct Sending<F> {
        #[pin]
        admission: Answer<F>,
    }
}

// One "ended" layer: a runner closed at admission hands back an answer that's already ended.
impl<F: Future> Future for Sending<F> {
    type Output = Answer<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().admission.poll(cx).map(|admitted| Answer {
            future: admitted.ok(),
        })
    }
}

impl<R: crate::call::SendRequest> crate::call::SendRequest for Request<R> {
    type Send = Sending<R::Send>;

    fn send(self) -> Self::Send {
        Sending {
            admission: Answer {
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

// Each target names its member in the impl header. Behind a generic `Target<H>` a browser
// worker runner couldn't tell this impl from its transport one.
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
            type Request<Fut> = Request<<&'a H as $call<S, I, O, Role>>::Request<Fut>>;

            fn dispatch<F, Fut>(self, operation: Operation, function: F, input: I, factory: fn(Self::Lease, I) -> Fut) -> Self::Request<Fut>
            where
                F: for<'s> AsyncFnOnce(&'s $($mutable)? S, I) -> O + Send + 'static,
                Fut: Future<Output = (Self::Lease, O)>,
            {
                Request($call::dispatch(self.target(), operation, function, input, factory))
            }
        }

        impl<'a, S: 'static, I, Role, $($generics)*>
            $opaque<S, I, Role, RunnerDispatch<H>> for &'a $target
        where
            H: 'a,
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
runner_targets!(calls);

#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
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
#[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
runner_targets!(transport);
