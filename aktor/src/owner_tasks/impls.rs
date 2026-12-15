use super::*;
use crate::queue::JobFrom;
use std::sync::Weak;

impl Default for External {
    fn default() -> Self {
        Self {
            inbox: Mutex::new(ExternalInbox::default()),
            pending: AtomicBool::new(false),
        }
    }
}

impl External {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        external: &Weak<Self>,
        admission: &Arc<Admission>,
        work: impl Future<Output = O> + Send + 'static,
        policy: AktorJob,
        from: JobFrom,
    ) -> AktorOwnerTask<O::Value, O::Error>
    where
        O: AktorJobOutput<Form> + 'static,
        O::Error: Send + 'static,
        O::Value: Send + 'static,
    {
        let receipt = AktorOwnerTask::new(policy);
        let owner = admission.owner.get();

        if let Some(jobs) = external.upgrade()
            && let Some(owner) = owner
        {
            let mut wake = None;
            let enqueue = |permit| {
                let output = receipt.output.clone();
                let job = receipt.shared.run(
                    work,
                    owner.clone(),
                    move |result| match result {
                        Ok(value) => lock(&output).value = Some(value),
                        Err(error) => lock(&output).error = Some(error),
                    },
                    Handover::Receipt,
                );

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
                    receipt.shared.finished.store(true, Ordering::Release);
                    drop(rejected);
                }
            }

            if let Some(wake) = wake {
                wake.wake_by_ref();
            }
        } else {
            receipt.shared.finished.store(true, Ordering::Release);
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
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(job))) {
                owner.unwinding(payload);
            }
        }
    }
}
