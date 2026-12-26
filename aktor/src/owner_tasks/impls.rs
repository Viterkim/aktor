use super::*;
use crate::{panic::catch, queue::JobFrom};
use std::sync::Weak;

impl Default for External {
    fn default() -> Self {
        Self {
            inbox: Mutex::new(ExternalInbox::default()),
            pending: AtomicBool::new(false),
            #[cfg(aktor_browser_threads)]
            polling: AtomicBool::new(false),
        }
    }
}

impl External {
    #[cfg(aktor_browser_threads)]
    pub fn is_polling(&self) -> bool {
        self.polling.load(Ordering::Relaxed)
    }

    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        external: &Weak<Self>,
        admission: &Arc<Admission>,
        work: impl Future<Output = O> + Send + 'static,
        policy: AktorAtStop,
        from: JobFrom,
    ) -> AktorJobReceipt<O::Value, O::Err>
    where
        O: AktorJobOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        let owner = admission.owner.get();
        let receipt = AktorJobReceipt::new(policy, owner.cloned());

        if let Some(jobs) = external.upgrade()
            && let Some(owner) = owner
        {
            let mut wake = None;
            let enqueue = |permit| {
                let output = receipt.output.clone();
                let job = receipt
                    .shared
                    .run(work, owner.clone(), move |result| match result {
                        Ok(value) => lock(&output).value = Some(value),
                        Err(error) => lock(&output).error = Some(error),
                    });

                let mut inbox = lock(&jobs.inbox);
                if inbox.jobs.is_empty() {
                    wake = inbox.wake.upgrade();
                }

                inbox.jobs.push(Tracked {
                    owner: owner.clone(),
                    shared: receipt.shared.clone(),
                    work: Some(Box::pin(job)),
                    permit: Some(permit),
                });
                jobs.pending.store(true, Ordering::Release);
            };

            match admission.admit_job(&receipt.shared, from, enqueue) {
                JobAdmission::Queued => {}
                JobAdmission::Closing(rejected) => {
                    *lock(&receipt.shared.result) = JobResult::Refused;
                    drop(rejected);
                }
            }

            if let Some(wake) = wake {
                wake.wake();
            }
        } else {
            *lock(&receipt.shared.result) = JobResult::Refused;
            drop(work);
        }

        receipt
    }
}
impl Drop for External {
    fn drop(&mut self) {
        let jobs = core::mem::take(&mut lock(&self.inbox).jobs);

        for job in jobs {
            let owner = job.owner.clone();
            if let Err(payload) = catch(|| drop(job)) {
                owner.unwinding(payload, None);
            }
        }
    }
}
