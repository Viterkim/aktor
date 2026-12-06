mod impls;

use super::*;
use crate::worker::browser::{opened, retirement_signal};
use crate::{
    AktorFailureInput, AktorGroup, AktorPhase, AktorStuck, AktorWorkerContract, AktorWorkerPhase,
    OwnerOutcome,
    worker::{Options, Worker},
};
use alloc::rc::Rc;
use core::cell::Cell;

pub struct AktorWorkerNew<C: AktorWorkerContract> {
    pub name: String,
    pub kind: kind::BrowserWebWorker<C>,
    pub config: C::Config,
    pub options: Options,
}

fn launch_worker<C: AktorWorkerContract>(
    setup: AktorWorkerNew<C>,
    context: AktorStartContext<AktorGroup>,
) -> Result<Worker<C>, StartFailure<C::StartError>> {
    let kill = context.group.killswitch();
    let worker = Worker::configured(
        &setup.kind.program,
        setup.options,
        &setup.config,
        setup.kind.stuck,
        (&setup.name, kill.clone()),
    );
    let worker = match worker {
        Ok(worker) => worker,
        Err(error) => {
            let kind = AktorExecution::BrowserWebWorker;
            context.group.validate_attempt(&setup.name, kind);
            let error = error.er_with(|cause| cause.public()).er_share();
            let source = crate::AktorFailureSource::actor(
                (),
                setup.name,
                kind,
                AktorPhase::Worker(AktorWorkerPhase::Setup),
            );
            let id =
                kill.observe_failure(AktorFailureInput::from_tree(source.er_add(error.clone())));
            kill.stop_startup(id);

            let mut start = LaunchError::new(AktorStartReason::WorkerHandshake);
            start.failure_id = Some(id);
            return Err(er_new!(start, error));
        }
    };
    register_worker(&worker, setup.name, setup.kind.stuck, context)
        .er_with(|err| LaunchError::new(err.reason))?;

    Ok(worker)
}

#[derive(Er)]
struct RegisterWorkerErr {
    reason: AktorStartReason,
}
fn register_worker<C: AktorWorkerContract>(
    worker: &Worker<C>,
    name: String,
    stuck: AktorStuck,
    mut context: AktorStartContext<AktorGroup>,
) -> ErResult<(), RegisterWorkerErr> {
    let control = worker.control();
    let shutdown = control.clone();
    let cancel = control.clone();
    let abandoned = control.clone();
    let owner = control;
    let confirming = retirement_signal(worker);
    let timed_out = Rc::new(Cell::new(false));
    let forced = timed_out.clone();

    if let Err(error) = context
        .group
        .register_owner(
            crate::group::shutdown::OwnerRegistration {
                name,
                kind: AktorExecution::BrowserWebWorker,
                stuck,
            },
            Box::new(move || {
                shutdown.shutdown();
            }),
            Box::new(move |last_cut| {
                if last_cut && stuck == AktorStuck::Leave {
                    abandoned.abandon();
                }
            }),
            Some(Box::new(move || {
                forced.set(true);
                cancel.give_up(stuck)
            })),
            Box::pin(async move {
                let retirement = confirming.await;

                OwnerOutcome {
                    retirement,
                    init: owner.init(),
                    ran_past_grace: timed_out.get(),
                }
            }),
        )
        .er_with(|error| RegisterWorkerErr::new(error.start_reason()))
    {
        worker.control().shutdown();
        return Err(error);
    }

    Ok(())
}
