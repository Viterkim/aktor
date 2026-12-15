macro_rules! runner_targets {
    ($implementation:ident) => {
        $implementation!(AktorRunnerHandle<H>, H);
        $implementation!(AktorRunnerOwner<H>, H: RunnerMember<Calls = AktorRunnerHandle<H>>);
        $implementation!(AktorRunner<H, P>, H: RunnerMember<Calls = AktorRunnerHandle<H>>, P);
        $implementation!(std::sync::Arc<AktorRunnerOwner<H>>, H: RunnerMember<Calls = AktorRunnerHandle<H>>);
        $implementation!(std::sync::Arc<AktorRunner<H, P>>, H: RunnerMember<Calls = AktorRunnerHandle<H>>, P);
        $implementation!(std::rc::Rc<AktorRunnerOwner<H>>, H: RunnerMember<Calls = AktorRunnerHandle<H>>);
        $implementation!(std::rc::Rc<AktorRunner<H, P>>, H: RunnerMember<Calls = AktorRunnerHandle<H>>, P);
    };
}

mod impls;
mod latest;
#[cfg(aktor_browser)]
pub use latest::AktorLatestResults;

use super::{
    AktorStarting, Member,
    group::{Create, Launch},
    membership::{Membership, Product},
};
use crate::{
    AktorGroup, AktorKillSwitch, AktorShutdownReport, AktorStartError, start_context::GroupCreation,
};
use alloc::{boxed::Box, string::String};
#[cfg(target_family = "wasm")]
use core::{future::Future, pin::Pin};
use er::*;
use parking_lot::Mutex;
use std::sync::Arc;

/// Returned on calls or `result()` when the runner stopped before answering.
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub struct AktorRunnerEnded;

/// Dropping the runner starts shutdown. Wait for it to close before reusing its resource.
#[must_use]
pub struct AktorRunner<H: RunnerMember, P = ()> {
    owner: AktorRunnerOwner<H>,
    product: ProductSlot<P>,
}

type ProductSlot<P> = Arc<Mutex<Option<TakeProduct<P>>>>;

struct Taken<P> {
    product: Option<TakeProduct<P>>,
    slot: ProductSlot<P>,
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

#[cfg(target_family = "wasm")]
type TakeProduct<P> = Box<dyn FnOnce() -> Option<P>>;
#[cfg(target_family = "wasm")]
type Waiting<T> = Pin<Box<dyn Future<Output = T>>>;

#[must_use]
pub struct AktorRunnerResult<P> {
    future: super::Exclusive<Waiting<Result<P, AktorRunnerEnded>>>,
}

struct Lifetime {
    kill: AktorKillSwitch,
}

/// A call handle can outlive the owner that stops the runner.
pub struct AktorRunnerHandle<H> {
    handle: H,
}

pub trait RunnerMember: Membership {
    type Actor: RunnerMember<Calls = Self::Calls>;
}

pub trait AktorApp: crate::start_context::Application {}

#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot start as a runner",
    label = "expected a runner actor setup or a tuple of runner actor setups",
    note = "Every member must be a runner actor setup. A start can only take handles from members listed before it."
)]
pub trait AktorRunnerActors<Path>:
    Member<Inputs = (), Group = AktorGroup, Handles: RunnerMember> + Launch<Path>
{
}

pub struct AktorRunnerSetup<A, F: FnOnce(AktorShutdownReport) -> O, O = ()> {
    pub actors: A,
    pub on_close: F,
    /// How long each member gets to finish calls, jobs and `end`.
    pub grace: core::time::Duration,
}

type Running<H, O, E> = Result<
    (
        AktorRunner<<H as RunnerMember>::Actor, <<H as Membership>::Product as Product>::Output>,
        O,
    ),
    (AktorStartError<E>, String),
>;

/// Await this to get the started runner. Dropping it starts shutdown.
#[must_use]
pub struct AktorRunnerStarting<S: Member<Group = AktorGroup>> {
    start: AktorStarting<S>,
    kill: AktorKillSwitch,
}

/// Launch the runner. Await it to get the initialized handles and their opened values.
#[track_caller]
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

pub struct AktorRunnerRequest<R>(R);

pin_project_lite::pin_project! {
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct AktorRunnerAnswer<F> {
        #[pin]
        future: Option<F>,
    }
}

pin_project_lite::pin_project! {
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct AktorRunnerSending<F> {
        #[pin]
        admission: AktorRunnerAnswer<F>,
    }
}
