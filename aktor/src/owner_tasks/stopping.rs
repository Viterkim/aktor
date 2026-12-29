use super::{Admission, Arc, JobOwner};
use crate::{AktorPhase, stopping::StopSend};
use std::sync::Weak;

#[derive(Clone)]
pub struct NativeStopping {
    admission: Arc<Admission>,
    pub owner: Arc<JobOwner>,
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

    #[cfg(all(aktor_remote, aktor_dedicated))]
    pub fn budget(&self) -> crate::AktorLimit {
        match self.owner.kill.deadline() {
            Some(at) => {
                let remaining = at.saturating_duration_since(std::time::Instant::now());
                crate::AktorLimit::For(remaining)
            }
            None => self.owner.kill.limit(),
        }
    }

    pub async fn stopped(&self) {
        self.admission.stop.stopped().await;
    }

    pub fn on_stop(&self, callback: impl FnOnce() + StopSend + 'static) -> Option<NativeStopGuard> {
        let owner = self.owner.clone();
        #[cfg(all(target_family = "wasm", not(feature = "bevy")))]
        let callback = crate::kept::local_callback(callback);
        let contained = Box::new(move || {
            crate::group::shutdown::contain_with(callback, &owner.kill, || {
                owner.source(AktorPhase::Background)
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
                || self.owner.source(AktorPhase::Drop),
            );
        }
    }
}
