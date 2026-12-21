mod impls;

use super::*;
use crate::worker::browser::{WorkerControl, opened};
use crate::{
    AktorFailureInput, AktorGroup, AktorPhase, AktorStuck, AktorWorkerContract, AktorWorkerPhase,
    OwnerOutcome,
    worker::{AktorWorker, AktorWorkerOptions},
};
use alloc::rc::Rc;
use core::cell::Cell;

pub struct AktorWorkerNew<C: AktorWorkerContract> {
    pub name: String,
    pub program: String,
    pub stuck: AktorStuck,
    pub config: C::Config,
    pub options: AktorWorkerOptions,
}

pub struct AktorWorkerOpened<C: AktorWorkerContract>(pub AktorWorkerNew<C>);

#[diagnostic::on_unimplemented(
    message = "this worker opens with a `{Self}`",
    label = "start `worker.opened()` to get `(worker, ready)`"
)]
pub trait AktorWorkerNoReady {}
impl AktorWorkerNoReady for () {}

fn launch_worker<C: AktorWorkerContract>(
    setup: AktorWorkerNew<C>,
    context: AktorStartContext<AktorGroup>,
) -> Result<AktorWorker<C>, StartFailure<C::StartError>> {
    let kill = context.group.killswitch();
    let caller = context.caller;
    let worker = AktorWorker::configured(
        &setup.program,
        setup.options,
        &setup.config,
        setup.stuck,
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
            let failure = source.er_add(error.clone()).er_at(caller);
            let id = kill.observe_failure(AktorFailureInput::from_tree(failure));
            kill.stop_startup(id);

            let mut start = LaunchError::new(AktorStartReason::WorkerHandshake);
            start.failure_id = Some(id);
            return Err(er_new!(start, error));
        }
    };
    register_worker(worker.control(), setup.name, setup.stuck, context)
        .inspect_err(|_| worker.control().shutdown())
        .er_with(|err| LaunchError::new(err.reason))?;

    Ok(worker)
}

#[derive(Er)]
struct RegisterWorkerErr {
    reason: AktorStartReason,
}
fn register_worker(
    control: WorkerControl,
    name: String,
    stuck: AktorStuck,
    mut context: AktorStartContext<AktorGroup>,
) -> ErResult<(), RegisterWorkerErr> {
    let shutdown = control.clone();
    let cancel = control.clone();
    let abandoned = control.clone();
    let owner = control;
    let timed_out = Rc::new(Cell::new(false));
    let forced = timed_out.clone();

    context
        .group
        .register_owner(
            crate::group::shutdown::OwnerRegistration {
                name,
                kind: AktorExecution::BrowserWebWorker,
                stuck,
                #[cfg(aktor_browser_threads)]
                release_parent: None,
            },
            Box::new(move || {
                shutdown.shutdown();
            }),
            Box::new(move |last_cut| match stuck {
                AktorStuck::Leave if last_cut => abandoned.abandon(),
                AktorStuck::Leave | AktorStuck::Kill => {}
            }),
            Some(Box::new(move || {
                forced.set(true);
                cancel.give_up(stuck)
            })),
            Box::pin(async move {
                let retirement = owner.retirement().await;

                OwnerOutcome {
                    retirement,
                    init: owner.init(),
                    ran_past_grace: timed_out.get(),
                }
            }),
        )
        .er_with(|error| RegisterWorkerErr::new(error.start_reason()))
}
