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
    lock::{Mutex, lock},
    start_context::{AktorStartContext, GroupCreation},
};
use alloc::string::String;
use core::convert::Infallible;
use std::sync::Arc;
use tokio::sync::oneshot;

/// After startup, `work` runs once with any earlier tuple handles you listed as arguments.
/// Return `()` or a `Result`. An `Err` fails the runner and you still get it from `result()`.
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

pub struct Ran<O>(Option<O>);

pub struct WorkProduct<T, E> {
    product: Slot<T, E>,
}

pub struct Working<H, P, Bound = H> {
    bind: fn(H) -> Bound,
    actor: H,
    committed: Option<oneshot::Sender<()>>,
    product: P,
}

type Slot<T, E> = Arc<Mutex<Option<Result<T, E>>>>;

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

// On `Err` we return the slot so the error drops outside the report lock even if the runner is already gone.
fn save<V, E>(
    kill: AktorKillSwitch,
    slot: Slot<V, E>,
    retire: impl FnOnce(),
) -> impl FnOnce(Result<Option<V>, E>) -> Option<Slot<V, E>> {
    move |job| match job {
        Ok(None) => None,
        // Ignore a product that arrives after the close report froze so `result()` matches the report.
        Ok(Some(value)) => {
            kill.before_report(|| *lock(&slot) = Some(Ok(value)));
            retire();

            None
        }
        Err(error) => {
            *lock(&slot) = Some(Err(error));

            Some(slot)
        }
    }
}
