use super::*;
use crate::AktorFailureInput;
use crate::queue::Admission;
use crate::{
    OwnerExit,
    panic::{Failure, dispose_with, panic_tree},
    report::SHUTDOWN_CUT,
};
use core::sync::atomic::Ordering;
use std::panic::{AssertUnwindSafe, catch_unwind};

impl Report {
    pub fn new(
        served: mpsc::UnboundedSender<Served>,
        name: String,
        kind: AktorExecution,
        kill: AktorKillSwitch,
        admission: Arc<Admission>,
    ) -> Self {
        Self {
            admission,
            served: Some(served),
            first_failure: None,
            kill,
            name,
            kind,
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
        before_stop: impl FnOnce(crate::FailureId),
    ) -> crate::Delivery {
        self.failed = true;
        self.kill.record_loss(
            AktorFailureInput::from_tree(er_new!(self.source(phase), cause)),
            true,
            Some(&self.admission.lost),
            before_stop,
        )
    }

    /// Whether the actor's latest results should stop waiting for an end that won't come clean.
    pub fn went_wrong(&self) -> bool {
        self.failed || self.outcome.ran_past_grace
    }

    pub fn source(&self, phase: crate::AktorPhase) -> crate::AktorFailureSource<()> {
        crate::AktorFailureSource::actor((), self.name.clone(), self.kind, phase)
    }

    pub fn failed(&mut self, failure: ErTree<crate::AktorFailureSource<()>>) -> crate::Delivery {
        let crate::AktorFailureSource::Actor { phase, .. } = &failure.top else {
            return self
                .kill
                .record_failure(AktorFailureInput::from_tree(failure), false, |_| {});
        };
        self.failed = true;
        let cause = matches!(
            phase,
            crate::AktorPhase::Call { .. }
                | crate::AktorPhase::Interval
                | crate::AktorPhase::Runner
                | crate::AktorPhase::Background
        )
        .then_some(&self.admission.lost);
        self.kill
            .record_loss(AktorFailureInput::from_tree(failure), false, cause, |_| {})
    }

    pub fn panicked(
        &mut self,
        phase: crate::AktorPhase,
        payload: Box<dyn Any + Send>,
    ) -> crate::Delivery {
        let payload = match payload.downcast::<crate::owner_tasks::JobPanic>() {
            Ok(panic) => {
                self.failed = true;
                self.first_failure.get_or_insert(panic.delivery.clone());
                if self.panic.is_none() {
                    self.panic = Some(panic.payload);
                } else {
                    self.dispose_panic(panic.payload);
                }
                return panic.delivery;
            }
            Err(payload) => payload,
        };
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
        let panic = panic_tree(&payload).er_share();

        let delivery = self.failed(self.source(phase).er_add(panic));
        self.first_failure.get_or_insert(delivery.clone());

        match self.panic {
            Some(_) => self.dispose_panic(payload),
            None => self.panic = Some(payload),
        }
        delivery
    }

    /// A panic payload can carry several, `dispose_with` drops them one at a time.
    fn dispose_panic(&mut self, payload: Box<dyn Any + Send>) {
        dispose_with(payload, |nested| {
            self.failed(er_new!(
                self.source(crate::AktorPhase::Drop),
                panic_tree(nested)
            ));
        });
    }

    pub fn capture<T>(
        &mut self,
        phase: crate::AktorPhase,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        match catch_unwind(AssertUnwindSafe(action)) {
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

    pub fn cut(&mut self) {
        if !self.cut {
            self.cut = true;
            let receipt = self.failed(er_new!(
                self.source(crate::AktorPhase::Runner),
                SHUTDOWN_CUT
            ));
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
            #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
            owner_lost: loss.is_some(),
            outcome: self.outcome.clone(),
        };

        if let Some(failure) = loss {
            self.kill.fail(failure);
        }

        // A user's destructor can block. Run it on the actor before telling the group we're done.
        if let Some(payload) = self.panic.take() {
            crate::group::shutdown::drop_panic(
                payload,
                &self.kill,
                self.source(crate::AktorPhase::Drop),
            );
        }

        // The group can finish before this owner does.
        let _ = served.send(outcome);
    }
}
#[derive(Er)]
struct OwnerGone;
impl Drop for Report {
    fn drop(&mut self) {
        if self.served.is_none() {
            return;
        }

        self.outcome.retirement = OwnerExit::StillRunning;

        let loss = (!std::thread::panicking()).then(|| {
            AktorFailureInput::from_tree(er_new!(self.source(crate::AktorPhase::Runner), OwnerGone))
        });
        self.send(loss);
    }
}

impl Due {
    pub(super) fn new() -> (Self, Arc<DueState>) {
        let state = Arc::new(DueState {
            done: AtomicBool::new(false),
            waker: AtomicWaker::new(),
        });

        (Self(state.clone()), state)
    }
}
impl Drop for Due {
    fn drop(&mut self) {
        self.0.done.store(true, Ordering::Release);
        self.0.waker.wake();
    }
}

impl DueState {
    pub fn done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }
}
