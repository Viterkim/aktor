use super::*;
use crate::{AktorAnswer, panic::catch, queue::JobFrom};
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
    ) -> AktorAnswer<O::Value, O::Err>
    where
        O: AktorOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        let owner = admission.owner.get();
        let answer = JobAnswer::new(policy, owner.cloned());

        if let Some(jobs) = external.upgrade()
            && let Some(owner) = owner
        {
            let mut wake = None;
            let enqueue = |permit| {
                let output = answer.output.clone();
                let job = answer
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
                    shared: answer.shared.clone(),
                    work: Some(Box::pin(job)),
                    permit: Some(permit),
                });
                jobs.pending.store(true, Ordering::Release);
            };

            match admission.admit_job(&answer.shared, from, enqueue) {
                JobAdmission::Queued => answer.shared.stop_if_closing(owner),
                JobAdmission::Closing(rejected) => {
                    answer.shared.refuse(owner);
                    drop(rejected);
                }
            }

            if let Some(wake) = wake {
                wake.wake();
            }
        } else {
            match owner {
                Some(owner) => answer.shared.refuse(owner),
                None => {
                    *lock(&answer.shared.result) = JobResult::Stopped;
                    answer.shared.ready.raise(report_waker_panic);
                }
            }
            drop(work);
        }

        AktorAnswer::job(answer)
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
