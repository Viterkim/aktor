mod impls;

use super::*;
use crate::kept::Kept;
use crate::worker::browser::{WorkerControl, opened};
use crate::{
    AktorFailureInput, AktorGroup, AktorGroupError, AktorPhase, AktorWebWorkerContract,
    AktorWorkerPhase, OwnerOutcome,
    group::{Owned, shutdown::on_this_thread},
    worker::{AktorWebWorker, WorkerCause},
};

pub struct AktorWebWorkerNew<S: AktorWebWorkerContract> {
    pub name: String,
    pub program: String,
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
    register_worker(worker.control(), setup.name, context)
        .inspect_err(|_| worker.control().shutdown())
        .er_with(|err| err.start_reason())?;

    Ok(worker)
}

struct OwnedWorker {
    // Keep a second copy for `cut` because a panic in `shutdown` empties `closing`.
    closing: Kept<WorkerControl>,
    ending: Kept<WorkerControl>,
}
impl Owned for OwnedWorker {
    fn close(&self) {
        self.closing.with(|control| control.shutdown());
    }

    fn cut(&self) -> bool {
        self.ending.with(|control| control.cut()).unwrap_or(false)
    }
}

fn register_worker(
    owner: WorkerControl,
    name: String,
    mut context: AktorStartContext<AktorGroup>,
) -> ErResult<(), AktorGroupError> {
    let owned = OwnedWorker {
        closing: Kept::new(owner.clone()),
        ending: Kept::new(owner.clone()),
    };

    context.group.register_owner(
        crate::group::shutdown::OwnerRegistration {
            name,
            kind: AktorExecution::BrowserWebWorker,
        },
        Box::new(owned),
        on_this_thread(async move {
            let retirement = owner.retirement().await;

            OwnerOutcome {
                retirement,
                init: owner.init(),
                ran_past_grace: owner.past_grace(),
            }
        }),
    )
}
