use super::{Admission, Arc, JobOwner};
use crate::{AktorFailureSource, AktorPhase};
use std::sync::Weak;

/// A native owner's side of [`AktorStopping`](crate::AktorStopping), its admission closing.
#[derive(Clone)]
pub struct NativeStopping {
    admission: Arc<Admission>,
    owner: Arc<JobOwner>,
}

#[must_use]
pub struct NativeStopGuard {
    admission: Weak<Admission>,
    owner: Arc<JobOwner>,
    id: usize,
}
impl NativeStopping {
    pub(super) fn new(admission: Arc<Admission>, owner: Arc<JobOwner>) -> Self {
        Self { admission, owner }
    }

    pub fn is_stopping(&self) -> bool {
        self.admission.stop.is_stopping()
    }

    pub async fn stopped(&mut self) {
        self.admission.stop.stopped().await;
    }

    /// `None` when the actor already stopped, the callback ran right here.
    pub fn on_stop(&self, callback: impl FnOnce() + Send + 'static) -> Option<NativeStopGuard> {
        let owner = self.owner.clone();
        let contained = Box::new(move || {
            crate::group::shutdown::contain_with(callback, &owner.kill, || {
                AktorFailureSource::Actor {
                    id: (),
                    name: owner.name.clone(),
                    kind: owner.kind,
                    phase: AktorPhase::Background,
                }
            });
        });

        match self.admission.stop.on_stop(contained) {
            Ok(id) => Some(NativeStopGuard {
                admission: Arc::downgrade(&self.admission),
                owner: self.owner.clone(),
                id,
            }),
            Err(contained) => {
                contained();
                None
            }
        }
    }
}
impl Drop for NativeStopGuard {
    fn drop(&mut self) {
        if let Some(admission) = self.admission.upgrade() {
            let removed = admission.stop.unregister(self.id);
            crate::group::shutdown::contain_with(
                || drop(removed),
                &self.owner.kill,
                || AktorFailureSource::Actor {
                    id: (),
                    name: self.owner.name.clone(),
                    kind: self.owner.kind,
                    phase: AktorPhase::Drop,
                },
            );
        }
    }
}
