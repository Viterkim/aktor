macro_rules! work_fields {
    ($kind:ty) => {
        const KIND: crate::AktorExecution = <$kind as crate::setup::AktorMode>::EXECUTION;

        fn actor_name(&self) -> &str {
            &self.setup.name
        }

        fn validate(&self) -> Result<(), crate::AktorSetupError> {
            Ok(())
        }
    };
}

#[cfg(aktor_browser_local)]
mod browser;
mod impls;

use super::{
    AktorLaunch, AktorMode, EndCallback,
    closures::AktorNoCleanup,
    group::{Launch, SharedReady, SharedSend},
};
use crate::{
    AktorGroup, AktorJob, AktorJobOutput, AktorKillSwitch, AktorNew, AktorStart, AktorWorkHandle,
    lock::{Mutex, lock},
    start_context::AktorStartContext,
};
use alloc::string::String;
use core::convert::Infallible;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Runs once and then ends the runner it's in. You get the handles of the actors it needs as arguments.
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

pub type Slot<T, E> = Arc<Mutex<Option<Result<T, E>>>>;

async fn wait_begin(mut gate: oneshot::Receiver<()>, kill: AktorKillSwitch, job: AktorJob) -> bool {
    tokio::select! {
        biased;
        result = &mut gate => result.is_ok() && kill.may_begin_work(job),
        () = kill.wait_stopping() => {
            // A sibling can finish just before we begin. Once everything is up only the job policy can cut us.
            kill.may_begin_work(job) && gate.await.is_ok()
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
