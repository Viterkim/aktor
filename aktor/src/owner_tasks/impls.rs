use super::*;
use crate::queue::JobFrom;
use std::sync::Weak;

impl External {
    #[track_caller]
    pub fn spawn<O, E>(
        external: &Weak<Self>,
        admission: &Arc<Admission>,
        work: impl Future<Output = O> + Send + 'static,
        policy: AktorJob,
        from: JobFrom,
    ) -> AktorOwnerTask<O::Value, E>
    where
        O: AktorJobOutput<E> + 'static,
        E: Send + Sync + 'static,
        O::Value: Send + 'static,
    {
        let receipt = AktorOwnerTask::new(policy);
        if let Some(jobs) = external.upgrade()
            && let Some(owner) = jobs.owner.get()
        {
            let enqueue = |permit| {
                let output = receipt.output.clone();
                let job = receipt.shared.run(
                    work,
                    owner.clone(),
                    move |result| match result {
                        Ok(value) => output.lock().value = Some(value),
                        Err(error) => output.lock().error = Some(error),
                    },
                    shared_job_error,
                    Handover::Receipt,
                );

                jobs.inbox.lock().push(Tracked {
                    owner: owner.clone(),
                    shared: receipt.shared.clone(),
                    work: Some(Box::pin(job)),
                    permit: Some(permit),
                });
                jobs.pending.store(true, Ordering::Release);
            };

            match admission.admit_job(&receipt.shared, from, enqueue) {
                JobAdmission::Queued => {
                    jobs.wake.wake();
                    return receipt;
                }
                JobAdmission::Closing => {}
            }
        } else {
            drop(work);
        }

        receipt.shared.finished.store(true, Ordering::Release);
        receipt
    }
}
impl Drop for External {
    fn drop(&mut self) {
        // The executor can lose the owner before it ever polls its inbox.
        for job in self.inbox.get_mut().drain(..) {
            let owner = job.owner.clone();
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(job))) {
                owner.unwinding(payload);
            }
        }
    }
}
