mod impls;

use super::*;
use crate::kept::Kept;
use crate::worker::browser::{WorkerControl, opened};
use crate::{
    AktorFailureInput, AktorGroup, AktorGroupError, AktorPhase, AktorStuck, AktorWebWorkerContract,
    AktorWorkerPhase, Cut, OwnerOutcome,
    group::{Owned, shutdown::on_this_thread},
    worker::{AktorWebWorker, WorkerCause},
};
use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub struct AktorWebWorkerNew<S: AktorWebWorkerContract> {
    pub name: String,
    pub program: String,
    pub stuck: AktorStuck,
    pub config: S::Config,
}

pub struct AktorWebWorkerConfigured<S: AktorWebWorkerContract> {
    setup: AktorWebWorkerNew<S>,
    capacity: usize,
}

fn launch_worker<S: AktorWebWorkerContract, R: 'static>(
    AktorWebWorkerConfigured { setup, capacity }: AktorWebWorkerConfigured<S>,
    context: AktorStartContext<AktorGroup>,
) -> Result<AktorWebWorker<S>, StartFailure> {
    let kill = context.group.killswitch();
    let caller = context.caller;
    let worker = AktorWebWorker::configured::<R>(
        &setup.program,
        capacity,
        &setup.config,
        setup.stuck,
        (&setup.name, kill.clone()),
    );
    let worker = match worker {
        Ok(worker) => worker,
        Err(error) => {
            let kind = AktorExecution::BrowserWebWorker;
            context.group.record_unstarted(&setup.name, kind);
            let error = error
                .er_with::<WorkerCause>(|cause| cause.public())
                .er_share();
            let source = crate::AktorFailureSource::actor(
                (),
                setup.name,
                kind,
                AktorPhase::Worker(AktorWorkerPhase::Setup),
            );
            let failure = source.er_add(error.clone()).er_at(caller);
            let id = kill.observe_failure(AktorFailureInput::from_tree(failure));
            kill.stop_startup(id);

            let start = LaunchError {
                reason: AktorStartReason::WorkerHandshake,
                failure_id: Some(id),
                init: None,
            };
            return Err(er_new!(start, error));
        }
    };
    register_worker(worker.control(), setup.name, setup.stuck, context)
        .inspect_err(|_| worker.control().shutdown())
        .er_with(|err| err.start_reason())?;

    Ok(worker)
}

struct OwnedWorker {
    // One each, because a `Kept` that panics loses what's in it.
    closing: Kept<WorkerControl>,
    abandoning: Kept<WorkerControl>,
    ending: Kept<WorkerControl>,
    stuck: AktorStuck,
    timed_out: Arc<AtomicBool>,
}
impl Owned for OwnedWorker {
    fn close(&self) {
        self.closing.with(|control| control.shutdown());
    }

    fn cut(&self, cut: Cut) {
        match (self.stuck, cut) {
            (AktorStuck::Leave, Cut::Last) => {
                self.abandoning.with(|control| control.abandon());
            }
            (AktorStuck::Leave, Cut::Call | Cut::All) | (AktorStuck::Cancel, _) => {}
        }
    }

    fn give_up(&self) -> bool {
        self.timed_out.store(true, Ordering::Relaxed);
        // The browser ends a worker with the thread that opened it.
        self.ending
            .with(|control| control.give_up())
            .unwrap_or(true)
    }
}

fn register_worker(
    control: WorkerControl,
    name: String,
    stuck: AktorStuck,
    mut context: AktorStartContext<AktorGroup>,
) -> ErResult<(), AktorGroupError> {
    let timed_out = Arc::new(AtomicBool::new(false));
    let owned = OwnedWorker {
        closing: Kept::new(control.clone()),
        abandoning: Kept::new(control.clone()),
        ending: Kept::new(control.clone()),
        stuck,
        timed_out: timed_out.clone(),
    };
    let owner = control;

    context.group.register_owner(
        crate::group::shutdown::OwnerRegistration {
            name,
            kind: AktorExecution::BrowserWebWorker,
            stuck,
        },
        Box::new(owned),
        on_this_thread(async move {
            let retirement = owner.retirement().await;

            OwnerOutcome {
                retirement,
                init: owner.init(),
                ran_past_grace: timed_out.load(Ordering::Relaxed) || owner.past_grace(),
            }
        }),
    )
}
