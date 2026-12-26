#[cfg(panic = "unwind")]
use super::running::WorkCut;
use super::{
    running::{Ended, Outcome},
    *,
};
use crate::{panic::catch, turn::Turn};

pub fn call(work: &Arc<Work>, body: ThreadBody) -> Outcome {
    if work.stopped_early() {
        let mut outcome = Outcome::unstarted();
        outcome.drops(body);
        return outcome;
    }

    work.runs();
    work.block();
    let mut turn = Turn::default();
    let _inside = work.enter();
    let called = catch(|| turn.poll(body));

    let ended = match called {
        Ok(output) => Ended::Returned(output),
        #[cfg(panic = "unwind")]
        Err(payload) if payload.is::<crate::work::NoAnswer>() => {
            Ended::Cut(WorkCut::DependencyClosed)
        }
        Err(payload) => Ended::Panicked(payload),
    };
    Outcome::new(ended, turn.quit)
}
