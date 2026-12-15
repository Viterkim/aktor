macro_rules! work_fields {
    ($closed:expr) => {
        fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
            Ok(())
        }

        fn actor_name(&self, _: GroupCreation) -> &str {
            &self.setup.name
        }

        fn needs_tokio_group(&self, _: GroupCreation) -> bool {
            crate::setup::group::needs_tokio(&self.setup.kind)
        }

        fn dependency(_: GroupCreation, pending: &Self::Pending) -> Self::Dependency {
            pending.actor.clone()
        }

        fn opened(
            _: GroupCreation,
            pending: Self::Pending,
        ) -> crate::setup::group::OpenResult<Self> {
            Ok((pending, ()))
        }

        fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> Self::Pending {
            Working {
                bind: core::convert::identity,
                actor: ($closed)(group, name),
                committed: None,
                product: WorkProduct {
                    product: Arc::default(),
                },
            }
        }
    };
}

#[cfg(aktor_browser_local)]
mod browser;
mod impls;

use super::{
    AktorLaunch, AktorMode, EndCallback, InvalidMember, Member,
    closures::AktorNoCleanup,
    group::Launch,
    membership::{Membership, Product, RunnerSend, Token},
    runner::{AktorRunnerHandle, RunnerMember},
};
use crate::{
    AktorGroup, AktorJob, AktorJobOutput, AktorKillSwitch, AktorNew, AktorStart,
    start_context::{AktorStartContext, GroupCreation},
};
use alloc::string::String;
use core::convert::Infallible;
use parking_lot::Mutex;
use std::sync::Arc;
use tokio::sync::oneshot;

/// After startup, `work` runs once with any earlier tuple handles it asks for.
/// Return `()` or a `Result`. An `Err` fails the runner and still goes to `result()`.
pub struct AktorWorkNew<Kind: AktorMode, Work, Args = (), Form = ()> {
    pub name: String,
    pub kind: Kind,
    pub work: <() as EndCallback<Work, (Args, Form)>>::Function,
    pub job: AktorJob,
}

pub struct AktorWorkWithEnd<Setup, End, EM> {
    setup: Setup,
    end: WorkEnd<<() as EndCallback<End, EM>>::Function>,
}

struct WorkEnd<F>(F);

#[diagnostic::on_unimplemented(
    message = "runner work can't return `{Self}`",
    label = "return `()`, or `Ok(value)` from a `Result` like an `aktor_spawn` job"
)]
pub trait WorkOutput<Form>: AktorJobOutput<Form> {
    type Product: RunnerSend + 'static;

    fn product(job: Result<Self::Value, Self::Error>) -> Self::Product;
}

pub struct Ran<O>(Option<O>);

pub struct WorkProduct<P> {
    product: Slot<P>,
}

pub struct Working<H, P, Bound = H> {
    bind: fn(H) -> Bound,
    actor: H,
    committed: Option<oneshot::Sender<()>>,
    product: P,
}

type Slot<P> = Arc<Mutex<Option<P>>>;

async fn wait_commit(mut gate: oneshot::Receiver<()>, kill: AktorKillSwitch) -> bool {
    tokio::select! {
        biased;
        result = &mut gate => result.is_ok(),
        () = kill.wait_stopping() => {
            // A sibling can finish between two sends. After commit only the job policy can cut us.
            !kill.is_starting() && gate.await.is_ok()
        }
    }
}

// Returns the slot on `Err` so a dropped runner's error drops outside the report lock.
fn save<V, E, P>(
    kill: AktorKillSwitch,
    slot: Slot<P>,
    product: fn(Result<V, E>) -> P,
    retire: impl FnOnce(),
) -> impl FnOnce(Result<Option<V>, E>) -> Option<Slot<P>> {
    move |job| match job {
        Ok(None) => None,
        // Ignore a product that arrives after the close report froze so `result()` matches the report.
        Ok(Some(value)) => {
            kill.before_report(|| *slot.lock() = Some(product(Ok(value))));
            retire();

            None
        }
        Err(error) => {
            *slot.lock() = Some(product(Err(error)));

            Some(slot)
        }
    }
}
