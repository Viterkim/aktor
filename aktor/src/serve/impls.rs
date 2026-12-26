use super::*;
use crate::{
    AktorFailureInput, OwnerExit,
    message::consumed,
    operation::hooks::AktorEach,
    panic::{Failure, catch, dispose_with, panics_in},
    queue::Admission,
    report::{RuntimeDroppedActor, SHUTDOWN_CUT},
    waker::{at_hand, wake_atomic},
};
use core::sync::atomic::Ordering;

pub fn hooks<S: 'static>(hooks: CallHooks<S>) -> CallHooks<dyn Any> {
    fn hook<S: 'static>(mut run: AktorEach<S>) -> AktorEach<dyn Any> {
        Box::new(move |state, operation| {
            let state = state.downcast_mut::<S>().unwrap_or_else(|| consumed());
            run(state, operation);
        })
    }

    CallHooks {
        before_each: hooks.before_each.map(hook),
        after_each: hooks.after_each.map(hook),
        turn: hooks.turn,
    }
}

impl Report {
    pub fn new(
        served: oneshot::Sender<Served>,
        owner: Arc<JobOwner>,
        admission: Arc<Admission>,
    ) -> Self {
        Self {
            admission,
            served: Some(served),
            first_failure: None,
            owner,
            outcome: OwnerOutcome {
                retirement: OwnerExit::StillRunning,
                init: crate::InitState::NeverEntered,
                ran_past_grace: false,
            },
            panic: None,
            cut: false,
            failed: false,
        }
    }

    pub fn fail_startup(
        &mut self,
        phase: crate::AktorPhase,
        cause: ErSharedTree<crate::AktorStartReason>,
        before_stop: &mut dyn FnMut(crate::FailureId, ErSharedTree<crate::AktorStartReason>),
    ) -> crate::Delivery {
        self.failed = true;
        self.owner.kill.record_loss(
            AktorFailureInput::from_tree(er_new!(self.source(phase), cause.clone())),
            true,
            Some(&self.admission.lost),
            |id| before_stop(id, cause),
        )
    }

    pub fn went_wrong(&self) -> bool {
        self.failed || self.outcome.ran_past_grace
    }

    pub fn source(&self, phase: crate::AktorPhase) -> crate::AktorFailureSource<()> {
        self.owner.source(phase)
    }

    pub fn failed(&mut self, failure: ErTree<crate::AktorFailureSource<()>>) -> crate::Delivery {
        let crate::AktorFailureSource::Actor { phase, .. } = &failure.top else {
            return self.owner.kill.record_failure(
                AktorFailureInput::from_tree(failure),
                false,
                |_| {},
            );
        };
        self.failed = true;
        let cause = matches!(
            phase,
            crate::AktorPhase::Call { .. }
                | crate::AktorPhase::Interval
                | crate::AktorPhase::Runner
                | crate::AktorPhase::Turn
                | crate::AktorPhase::Background
        )
        .then_some(&self.admission.lost);
        self.owner
            .kill
            .record_loss(AktorFailureInput::from_tree(failure), false, cause, |_| {})
    }

    pub fn panicked(
        &mut self,
        phase: crate::AktorPhase,
        payload: Box<dyn Any + Send>,
    ) -> crate::Delivery {
        match payload.downcast::<Failure>() {
            Ok(failure) => {
                let primary = self.panicked(phase, failure.payload);
                for payload in failure.later {
                    self.panicked(crate::AktorPhase::Drop, payload);
                }
                primary
            }
            Err(payload) => self.record_panic(phase, payload),
        }
    }

    fn record_panic(
        &mut self,
        phase: crate::AktorPhase,
        payload: Box<dyn Any + Send>,
    ) -> crate::Delivery {
        let delivery = self.failed(self.source(phase).er_add(panics_in(&payload)));
        self.first_failure.get_or_insert(delivery.clone());

        match self.panic {
            Some(_) => self.dispose_panic(payload),
            None => self.panic = Some(payload),
        }
        delivery
    }

    fn dispose_panic(&mut self, payload: Box<dyn Any + Send>) {
        dispose_with(payload, |nested| {
            self.failed(er_new!(
                self.source(crate::AktorPhase::Drop),
                panics_in(nested)
            ));
        });
    }

    pub fn capture<T>(
        &mut self,
        phase: crate::AktorPhase,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        match catch(action) {
            Ok(output) => Some(output),
            Err(payload) => {
                self.panicked(phase, payload);
                None
            }
        }
    }

    pub fn dispose(&mut self, value: impl Sized) {
        self.capture(crate::AktorPhase::Drop, || drop(value));
    }

    pub fn cut(&mut self, phase: crate::AktorPhase) {
        if !self.cut {
            self.cut = true;
            let receipt = self.failed(er_new!(self.source(phase), SHUTDOWN_CUT));
            self.first_failure.get_or_insert(receipt);
        }
    }

    pub fn finish(mut self) {
        self.send(None);
    }

    fn send(&mut self, loss: Option<crate::AktorFailureInput>) {
        let Some(served) = self.served.take() else {
            return;
        };

        let outcome = Served {
            #[cfg(aktor_task)]
            owner_lost: loss.is_some() || std::thread::panicking(),
            outcome: self.outcome,
        };

        if let Some(failure) = loss {
            self.owner.kill.fail(failure);
        }

        // A user's destructor can block, so run it on the actor before we tell the group we're done.
        if let Some(payload) = self.panic.take() {
            crate::group::shutdown::drop_panic(
                payload,
                &self.owner.kill,
                self.source(crate::AktorPhase::Drop),
            );
        }

        let _ = served.send(outcome);
    }
}
impl Drop for Report {
    fn drop(&mut self) {
        if self.served.is_none() {
            return;
        }

        self.outcome.retirement = OwnerExit::StillRunning;

        let loss = (!std::thread::panicking()).then(|| {
            AktorFailureInput::from_tree(er_new!(
                self.source(crate::AktorPhase::Runner),
                RuntimeDroppedActor
            ))
        });
        self.send(loss);
    }
}

impl Drop for Due {
    fn drop(&mut self) {
        self.0.done.store(true, Ordering::Release);
        wake_atomic(&self.0.waker, at_hand);
    }
}

shows! {
    [] Due;
}
