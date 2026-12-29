use super::*;
use crate::{AktorFailureInput, AktorPhase, OwnerExit, OwnerOutcome, lock::lock};

pub fn send_outcome(outcome_tx: &OutcomeSender, served: Served) {
    let sender = lock(outcome_tx).take();

    if let Some(sender) = sender {
        let _ = sender.send(served);
    }
}

#[cfg(aktor_dedicated)]
pub fn fail_before_start<E: core::error::Error + Send + Sync + 'static>(
    outcome_tx: &OutcomeSender,
    owner: &JobOwner,
    error: ErSharedTree<E>,
) {
    // Shutdown can run inline and wait for this outcome.
    send_outcome(outcome_tx, unstarted());
    report_start_failure(owner, error);
}

pub fn report_start_failure<E: core::error::Error + Send + Sync + 'static>(
    owner: &JobOwner,
    error: ErSharedTree<E>,
) {
    let failure = er_new!(owner.source(AktorPhase::Start), error);
    owner
        .kill
        .fail_startup(AktorFailureInput::from_tree(failure));
}

pub fn unstarted() -> Served {
    Served {
        #[cfg(aktor_task)]
        owner_lost: false,
        outcome: OwnerOutcome {
            retirement: OwnerExit::Released,
            init: crate::InitState::NeverEntered,
            ran_past_grace: false,
        },
    }
}
