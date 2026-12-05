#[cfg(all(
    feature = "browser_local",
    target_family = "wasm",
    target_os = "unknown"
))]
mod browser;

#[cfg(aktor_dedicated)]
use super::{
    AktorLaunch, AktorMode, InvalidMember, arguments::CallStart, closures::EachHook, kind,
};
use super::{
    membership::{Membership, Product, RunnerSend, Token},
    runner::{AktorRunnerHandle, RunnerMember},
};
#[cfg(aktor_dedicated)]
use crate::setup::{Member, group::Launch};
#[cfg(aktor_dedicated)]
use crate::{
    AktorGroup, AktorNew, AktorStart, AktorStartReason, aktor_retire,
    start_context::{AktorStartContext, GroupCreation},
};
use crate::{AktorJob, AktorJobOutput};
use alloc::string::String;
use core::{
    convert::Infallible,
    future::{Future, Ready, ready},
};
#[cfg(aktor_dedicated)]
use er::*;
use parking_lot::Mutex;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Finite work starts after all the runner's initializers commit. It returns like an
/// `aktor_spawn` job: `()`, or a `Result` whose `Err` fails the runner. `result()` still gets
/// the typed error, its text is in the close report.
pub struct AktorWork<I> {
    init: I,
    policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
}

impl AktorWork<()> {
    #[track_caller]
    pub fn run<F>(work: F, policy: AktorJob) -> AktorWork<F> {
        AktorWork {
            init: work,
            policy,
            caller: core::panic::Location::caller(),
        }
    }
}

/// What `result()` gives back for a work's output. `()` stays `()`, a `Result` keeps its value
/// and its typed error, like a job receipt.
#[diagnostic::on_unimplemented(
    message = "runner work can't return `{Self}`",
    label = "return `()`, or `Ok(value)` from a `Result` like an `aktor_spawn` job"
)]
pub trait WorkOutput<E>: AktorJobOutput<E> {
    type Product: RunnerSend + 'static;

    fn product(job: Result<Self::Value, E>) -> Self::Product;
}
impl WorkOutput<Infallible> for () {
    type Product = ();

    fn product(job: Result<(), Infallible>) {
        match job {
            Ok(()) => {}
            Err(never) => match never {},
        }
    }
}
impl<T: RunnerSend + 'static, E: RunnerSend + 'static, X: Into<(E, String)>> WorkOutput<E>
    for Result<T, X>
{
    type Product = Result<T, E>;

    fn product(job: Result<T, E>) -> Self::Product {
        job
    }
}

/// The work's output, `None` when the runner stopped before the work started.
#[cfg(aktor_dedicated)]
pub struct Ran<O>(Option<O>);
#[cfg(aktor_dedicated)]
impl<E, O: AktorJobOutput<E>> AktorJobOutput<E> for Ran<O> {
    type Value = Option<O::Value>;

    fn into_job(self) -> Result<Option<O::Value>, (E, String)> {
        match self.0 {
            Some(output) => output.into_job().map(Some),
            None => Ok(None),
        }
    }
}

/// The work's product on its way to `result()`. Empty when the work never got that far.
pub struct WorkProduct<P> {
    product: Arc<Mutex<Option<P>>>,
}
impl<P: RunnerSend + 'static> Product for WorkProduct<P> {
    type Output = P;

    fn take(self, _: Token) -> Option<P> {
        self.product.lock().take()
    }
}

pub trait WorkInit<H> {
    type Inputs;
    type State;
    type Opened;
    type Run;
    type Error;
    type Future: Future<Output = Result<((Self::State, Self::Run), Self::Opened), Self::Error>>;
    fn initialize(self, inputs: Self::Inputs) -> Self::Future;
}

impl<H, F: FnOnce(H) -> Fut, Fut: Future> WorkInit<H> for F {
    type Inputs = ();
    type State = ();
    type Opened = ();
    type Run = F;
    type Error = (Infallible, String);

    type Future = Ready<Result<(((), F), ()), Self::Error>>;

    fn initialize(self, (): ()) -> Self::Future {
        ready(Ok((((), self), ())))
    }
}

#[cfg(aktor_dedicated)]
impl<H, I, Args, Fut, S, X, Run> WorkInit<H> for AktorStart<I, Args>
where
    I: CallStart<Args, Future = Fut>,
    Fut: Future<Output = Result<(S, Run), X>>,
{
    type Inputs = Args;
    type State = S;
    type Run = Run;
    type Opened = ();
    type Error = X;

    type Future = futures_util::future::MapOk<Fut, fn((S, Run)) -> ((S, Run), ())>;

    fn initialize(self, inputs: Args) -> Self::Future {
        use futures_util::TryFutureExt;
        self.0.call(inputs).map_ok(|pair| (pair, ()))
    }
}

#[cfg(aktor_dedicated)]
impl<H, I, Args, Fut, S, R, X, Run> WorkInit<H> for super::initial::OpenedInit<I, Args>
where
    I: FnOnce(Args) -> Fut,
    Fut: Future<Output = Result<((S, Run), R), X>>,
{
    type Inputs = Args;
    type State = S;
    type Run = Run;
    type Opened = R;
    type Error = X;
    type Future = Fut;

    fn initialize(self, inputs: Args) -> Fut {
        (self.0)(inputs)
    }
}

pub struct Working<H, P, Bound = H> {
    bind: fn(H) -> Bound,
    actor: H,
    committed: oneshot::Sender<H>,
    product: WorkProduct<P>,
}

impl<H: super::role::Bind<R>, P, R> super::role::Bind<R> for Working<H, P> {
    type Handle = Working<H, P, H::Handle>;

    fn bind(self) -> Self::Handle {
        Working {
            actor: self.actor,
            committed: self.committed,
            product: self.product,
            bind: H::bind,
        }
    }
}

impl<H: Clone, P: RunnerSend + 'static, Bound> RunnerMember for Working<H, P, Bound>
where
    Bound: RunnerMember<Actor = Bound, Calls = AktorRunnerHandle<Bound>, Product = ()>,
{
    type Actor = Bound;
}
impl<H: Clone, P: RunnerSend + 'static, Bound> Membership for Working<H, P, Bound>
where
    Bound: RunnerMember<Actor = Bound, Calls = AktorRunnerHandle<Bound>, Product = ()>,
{
    type Calls = AktorRunnerHandle<Bound>;
    type Product = WorkProduct<P>;

    fn member(self, token: Token) -> (Self::Calls, Self::Product) {
        // A concurrently stopped owner can already have dropped its work.
        let _ = self.committed.send(self.actor.clone());
        ((self.bind)(self.actor).member(token).0, self.product)
    }
}

#[cfg(aktor_dedicated)]
macro_rules! working {
    ($kind:ident, $handle:ident, $spawn:ident, $begin:ident, $tokio:literal, $end:path, $closed:expr $(, $send:ident)?) => {
        impl<S, Init, R, Run, Fut, O, IE, X, E, End, EM, Before, After> Member
            for AktorNew<S, AktorWork<Init>, kind::$kind, End, (EM, IE, E), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: WorkInit<crate::$handle<S>, State = S, Opened = R, Run = Run, Error = X> + Send + 'static,
            Init::Inputs: Send + 'static,
            Init::Future: 'static $(+ $send)?,
            R: Send + 'static,
            Run: FnOnce(crate::$handle<S>) -> Fut + 'static $(+ $send)?,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: WorkOutput<E> + 'static,
            IE: Send + 'static,
            X: Into<(IE, String)> + 'static $(+ $send)?,
            E: 'static,
            End: $end + Send + 'static,
            EM: 'static,
            Before: EachHook<<kind::$kind as AktorMode>::Each<S>>,
            After: EachHook<<kind::$kind as AktorMode>::Each<S>>,
        {
            type Inputs = Init::Inputs;

            type Dependency = crate::$handle<S>;
            type Membership = AktorWork<Init>;
            type Group = AktorGroup;
            type Handles = Working<crate::$handle<S>, O::Product>;
            type Pending = (Self::Handles, oneshot::Receiver<R>);
            type Opened = R;
            type Error = IE;
        }

        impl<S, Init, R, Run, Fut, O, IE, X, E, End, EM, Before, After> Launch
            for AktorNew<S, AktorWork<Init>, kind::$kind, End, (EM, IE, E), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: WorkInit<crate::$handle<S>, State = S, Opened = R, Run = Run, Error = X> + Send + 'static,
            Init::Inputs: Send + 'static,
            Init::Future: 'static $(+ $send)?,
            R: Send + 'static,
            Run: FnOnce(crate::$handle<S>) -> Fut + 'static $(+ $send)?,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: WorkOutput<E> + 'static,
            IE: Send + 'static,
            X: Into<(IE, String)> + 'static $(+ $send)?,
            E: 'static,
            End: $end + Send + 'static,
            EM: 'static,
            Before: EachHook<<kind::$kind as AktorMode>::Each<S>>,
            After: EachHook<<kind::$kind as AktorMode>::Each<S>>,
        {
            fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
                super::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
            }

            fn actor_name(&self, _: GroupCreation) -> &str {
                &self.name
            }

            fn needs_tokio_group(&self, _: GroupCreation) -> bool {
                $tokio
            }

            fn dependency(_: GroupCreation, pending: &<Self as Member>::Pending) -> <Self as Member>::Dependency {
                pending.0.actor.clone()
            }

            fn opened(_: GroupCreation, pending: <Self as Member>::Pending) -> crate::setup::group::OpenResult<Self> {
                super::initial::opened(pending)
            }

            fn begin(&self, _: GroupCreation, group: &mut AktorGroup) -> ErResult<(), AktorStartReason> {
                group.$begin().er_with(|error| error.start_reason())
            }

            fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> <Self as Member>::Pending {
                let product = WorkProduct { product: Arc::default() };
                (Working { bind: core::convert::identity, actor: ($closed)(group, name), committed: oneshot::channel().0, product }, oneshot::channel().1)
            }

            fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Init::Inputs) -> AktorLaunch<Self> {
                let slot = Arc::new(Mutex::new(None));
                let product = WorkProduct { product: slot.clone() };
                let (committed, gate) = oneshot::channel();
                let kill = context.group.killswitch();
                let stopping = kill.wait_stopping();
                let AktorWork { init, policy, caller } = self.start;
                let setup = AktorNew::<_, _, _, _, (EM, IE), _, _> {
                    name: self.name,
                    kind: self.kind,
                    start: AktorStart::TryOpened(move || async move {
                        let ((state, run), opened) = init.initialize(inputs).await.into_job()?;
                        let work = async move {
                            let actor = tokio::select! {
                                biased;
                                result = gate => match result {
                                    Ok(actor) => Some(actor),
                                    Err(_) => None,
                                },
                                () = stopping => None,
                            };

                            match actor {
                                Some(actor) => Ran(Some(run(actor).await)),
                                None => Ran(None),
                            }
                        };

                        // A product that lands after the close report froze (an owner left past
                        // grace) never counts, result() says the runner ended like the report does.
                        let save = move |job: Result<Option<O::Value>, E>| match job {
                            Ok(None) => None,
                            Ok(Some(value)) => {
                                kill.before_report(|| *slot.lock() = Some(O::product(Ok(value))));
                                aktor_retire();

                                None
                            }
                            // Already under the report's lock, with WithReport the job only hands an
                            // error on when its failure made it into the report. The slot goes back
                            // out, if the runner was dropped it's the last owner of the error, and
                            // that error mustn't drop under the lock.
                            Err(error) => {
                                *slot.lock() = Some(O::product(Err(error)));

                                Some(slot)
                            }
                        };

                        crate::owner_tasks::$spawn(
                            work,
                            policy,
                            caller,
                            crate::owner_tasks::local_job_error,
                            save,
                            crate::owner_tasks::Handover::WithReport,
                        );

                        Ok::<_, (IE, String)>((state, opened))
                    }),
                    end: self.end,
                    hooks: self.hooks,
                    capacity: self.capacity,
                };

                let ((actor, opened), started, owners) = Launch::launch(setup, context, ())?;
                Ok(((Working { actor, committed, product, bind: core::convert::identity }, opened), started, owners))
            }
        }
    };
}
#[cfg(all(feature = "tokio", aktor_dedicated))]
working!(
    TokioThread, Aktor, spawn_local, start, true,
    crate::setup::closures::AktorEndCall<S, EM, Error: Send + Sync + 'static>,
    |g: &AktorGroup, name| crate::Aktor::closed_handle(name, g.killswitch())
);
#[cfg(all(feature = "std_thread", aktor_dedicated))]
working!(
    StdThread, Aktor, spawn_local, start_standard, false,
    crate::setup::closures::AktorEndCall<S, EM, Error: Send + Sync + 'static>,
    |g: &AktorGroup, name| crate::Aktor::closed_handle(name, g.killswitch())
);
#[cfg(all(feature = "tokio", aktor_dedicated))]
working!(
    TokioTask, AktorTask, spawn, start, true,
    crate::setup::closures::AktorSendEnd<S, EM>,
    |g: &AktorGroup, name| crate::AktorTask::closed_handle(name, g.killswitch()),
    Send
);
