use super::*;
use crate::{AktorFailureInput, AktorPhase, OwnerExit, OwnerOutcome, lock::lock};

pub fn last_word(told: &LastWord, served: Served) {
    let sender = lock(told).take();

    if let Some(sender) = sender {
        let _ = sender.send(served);
    }
}

#[cfg(aktor_dedicated)]
pub fn never_ran<E: core::error::Error + Send + Sync + 'static>(
    told: &LastWord,
    owner: &JobOwner,
    error: ErSharedTree<E>,
) {
    // The last word has to go first. With no thread left the close runs inside of `refuse` and waits for it.
    last_word(told, never_entered());
    refuse(owner, error);
}

pub fn refuse<E: core::error::Error + Send + Sync + 'static>(
    owner: &JobOwner,
    error: ErSharedTree<E>,
) {
    let failure = er_new!(owner.source(AktorPhase::Start), error);
    owner
        .kill
        .fail_startup(AktorFailureInput::from_tree(failure));
}

pub fn never_entered() -> Served {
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
