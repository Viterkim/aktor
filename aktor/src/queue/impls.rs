use super::*;
use crate::lock::lock;
use crate::message::{AktorStateError, AktorStateResult};
use crate::owner_tasks::External;
use crate::panic::Failure;
use crate::{AktorFailureInput, AktorJob, AktorJobOutput, AktorOwnerTask, AktorPhase};

use core::future::Future;
use er::*;
use std::sync::atomic::Ordering;

pub fn channel<M: Send + 'static>(
    capacity: usize,
) -> AktorStateResult<(Arc<HandleInner<M>>, Mailbox<M>)> {
    if capacity == 0 {
        return Err(AktorStateError::ZeroCapacity);
    }

    if capacity > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(AktorStateError::CapacityTooLarge);
    }

    Ok(build(capacity))
}

pub fn closed_channel<M: Send + 'static>() -> (Arc<HandleInner<M>>, Mailbox<M>) {
    build(1)
}

fn build<M: Send + 'static>(capacity: usize) -> (Arc<HandleInner<M>>, Mailbox<M>) {
    let (sender, receiver, admission) = mailbox::channel(capacity);
    let (finished, waiting) = watch::channel(
        false,
        #[cfg(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        ))]
        {
            let admission = Arc::downgrade(&admission);
            Box::new(move |payload| {
                if let Some(admission) = admission.upgrade()
                    && let Some(owner) = admission.owner.get()
                {
                    let failure = er_new!(
                        owner.source(AktorPhase::Drop),
                        crate::panic::panic_tree(payload)
                    );
                    owner.kill.fail(AktorFailureInput::from_tree(failure));
                }
            })
        },
    );

    let jobs = Arc::new(External::default());
    let handle = Arc::new(HandleInner {
        jobs: Arc::downgrade(&jobs),
        sender,
        finished: waiting,
        admission: admission.clone(),
    });

    (
        handle,
        Mailbox {
            jobs,
            receiver,
            admission,
            finished,
        },
    )
}

impl<M> HandleInner<M> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: AktorJob,
        from: JobFrom,
    ) -> AktorOwnerTask<O::Value, O::Error>
    where
        O: AktorJobOutput<Form> + 'static,
        O::Error: Send + 'static,
        O::Value: Send + 'static,
    {
        External::spawn(&self.jobs, &self.admission, work, policy, from)
    }

    pub fn request_close(&self) {
        self.admission.close(&|| self.sender.nudge());
    }
}

impl Admission {
    pub fn new(close_mailbox: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            owner: Default::default(),
            lost: Default::default(),
            terminal: Default::default(),
            #[cfg(aktor_dedicated)]
            actor: Default::default(),
            receiver_closed: false.into(),
            close_mailbox: Box::new(close_mailbox),
            state: Mutex::new(AdmissionState {
                refused: None,
                sessions: Vec::new(),
                prune_at: 64,
                jobs: BTreeMap::new(),
                #[cfg(not(target_family = "wasm"))]
                stopping_callbacks: None,
            }),
            stop: Default::default(),
        }
    }

    #[cfg(aktor_dedicated)]
    pub fn manage(&self, group: crate::AktorKillSwitch, name: &str) {
        self.actor.get_or_init(|| Actor {
            runner: group.is_runner(),
            group,
            name: name.into(),
        });
    }

    #[cfg(aktor_dedicated)]
    pub fn actor(&self) -> Option<&Actor> {
        self.actor.get()
    }

    #[cfg(aktor_dedicated)]
    pub fn runner(&self) -> Option<(&crate::AktorKillSwitch, &str)> {
        self.actor()
            .filter(|actor| actor.runner)
            .map(|actor| (&actor.group, actor.name.as_str()))
    }

    #[cfg(aktor_dedicated)]
    pub fn runner_closing(&self) -> bool {
        self.runner().is_some_and(|(group, _)| group.is_stopping())
    }

    pub fn phase(&self) -> Phase {
        match self.stop.is_stopping() {
            false => Phase::Running,
            true => Phase::Closing,
        }
    }

    pub fn calls_closed(&self) -> bool {
        self.phase().is_closing()
    }

    pub fn push<M>(&self, sender: &mailbox::Sender<M>, message: M) -> Result<(), M> {
        let (ready, stuck) = sender.commit_pushed(message, self)?;
        if let Some(stuck) = stuck
            && let Some(owner) = self.owner.get()
        {
            let failure = er_new!(owner.source(AktorPhase::Runner), stuck);
            owner.kill.record_loss(
                AktorFailureInput::from_tree(failure),
                false,
                Some(&self.lost),
                |_| {},
            );
            sender.nudge();
        }

        ready.wake();
        Ok(())
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub fn refused_call(&self) -> crate::message::ForwardError {
        let receipt = lock(&self.state).refused.clone();
        crate::queue::forward((crate::delivery::RemoteOutcome::NotAdmitted, receipt))
    }

    pub fn admit_job<F: FnOnce(JobPermit)>(
        self: &Arc<Self>,
        job: &Arc<crate::owner_tasks::Shared>,
        from: JobFrom,
        push: F,
    ) -> JobAdmission<F> {
        let mut state = lock(&self.state);
        let runner_closing = match from {
            JobFrom::Member => false,
            #[cfg(aktor_dedicated)]
            JobFrom::Runner => self.runner_closing(),
        };
        if self.is_closed() || runner_closing {
            return JobAdmission::Closing(push);
        }

        let id = Arc::as_ptr(job) as usize;
        state.jobs.insert(id, job.clone());

        push(JobPermit {
            admission: self.clone(),
            id,
        });
        drop(state);
        JobAdmission::Queued
    }

    pub(crate) fn cut_jobs(&self, owner: &crate::owner_tasks::JobOwner, last_cut: bool) {
        let jobs = self.jobs((!last_cut).then_some(AktorJob::FinishBeforeEnd));
        for job in jobs {
            match job.policy {
                AktorJob::DropAtStop => {}
                AktorJob::FinishBeforeEnd => job.cut(owner),
            }
            if last_cut {
                job.abandon(owner);
            }
        }
    }

    fn jobs(&self, policy: Option<AktorJob>) -> Vec<Arc<crate::owner_tasks::Shared>> {
        let state = lock(&self.state);

        state
            .jobs
            .values()
            .filter(|job| policy.is_none_or(|policy| job.policy == policy))
            .cloned()
            .collect()
    }

    pub fn register_session(&self, callback: Arc<dyn Fn(Phase) -> bool + Send + Sync>) {
        let phase = {
            let mut state = lock(&self.state);

            while state
                .sessions
                .last()
                .is_some_and(|session| session.strong_count() == 0)
            {
                state.sessions.pop();
            }

            if state.sessions.len() >= state.prune_at {
                state.sessions.retain(|session| session.strong_count() != 0);
                state.prune_at = state.sessions.len().saturating_mul(2).max(64);
            }

            state.sessions.push(Arc::downgrade(&callback));
            self.phase()
        };

        callback(phase);
    }

    pub fn shutdown(self: &Arc<Self>) {
        self.close(&|| {});
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.stop.is_stopping() || self.receiver_closed.load(Ordering::Acquire)
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) async fn wait_callbacks(&self) -> std::io::Result<()> {
        let waiting = lock(&self.state).stopping_callbacks.take();
        if let Some(mut waiting) = waiting
            && let Some(error) = waiting.recv().await
        {
            return Err(error);
        }

        Ok(())
    }

    pub(crate) fn close(self: &Arc<Self>, nudge: &dyn Fn()) {
        #[cfg(not(target_family = "wasm"))]
        let mut callbacks = None;

        let stop_waits = {
            let mut state = lock(&self.state);

            let waits = self.stop.close();
            if waits.is_some() {
                state.refused = self.lost.get().cloned();

                #[cfg(not(target_family = "wasm"))]
                if self.stop.has_callbacks() {
                    let (running, waiting) = tokio::sync::mpsc::channel(1);
                    state.stopping_callbacks = Some(waiting);
                    callbacks = Some(running);
                }
            }
            waits
        };
        let Some(stop_waits) = stop_waits else {
            nudge();
            return;
        };

        let mut first = None;
        Failure::catch(&mut first, &self.close_mailbox);
        Failure::catch(&mut first, nudge);
        for waker in stop_waits {
            Failure::catch(&mut first, || waker.wake());
        }
        for job in self.jobs(Some(AktorJob::DropAtStop)) {
            Failure::catch(&mut first, || job.stop());
        }
        #[cfg(not(target_family = "wasm"))]
        if let Some(callbacks) = callbacks {
            let admission = self.clone();
            let running = callbacks.clone();
            if let Err(error) = crate::impls::spawn_thread(
                "aktor stop callbacks",
                Box::new(move || {
                    admission.run_callbacks();
                    drop(running);
                }),
            ) {
                drop(callbacks.try_send(error));
            }
        }
        #[cfg(target_family = "wasm")]
        self.run_callbacks();

        let callbacks: Vec<_> = {
            let mut state = lock(&self.state);

            state.sessions.retain(|session| session.strong_count() != 0);
            state.sessions.iter().filter_map(Weak::upgrade).collect()
        };

        for callback in callbacks {
            Failure::catch(&mut first, || {
                callback(Phase::Closing);
            });
        }

        if let Some(failure) = first {
            failure.resume();
        }
    }

    fn run_callbacks(&self) {
        while let Some(stop) = self.stop.next_callback() {
            stop();
        }
    }
}

impl Phase {
    pub fn is_closing(self) -> bool {
        match self {
            Phase::Running => false,
            Phase::Closing => true,
        }
    }
}

impl Drop for JobPermit {
    fn drop(&mut self) {
        let job = lock(&self.admission.state).jobs.remove(&self.id);
        drop(job);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        listener::Handle,
        message::call_async,
        operation::{AktorOperation, hooks::CallHooks},
        serve::Mail,
    };
    use futures_util::FutureExt;
    use std::{
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
        task::{Context, Wake, Waker},
    };

    struct ReenterAdmission {
        handle: Handle<usize>,
        called: AtomicBool,
    }
    impl Wake for ReenterAdmission {
        fn wake(self: Arc<Self>) {
            if !self.called.swap(true, Ordering::SeqCst) {
                assert!(!self.handle.inner.admission.state.is_locked());

                call_async(
                    &self.handle,
                    AktorOperation {
                        name: "test",
                        caller: std::panic::Location::caller(),
                    },
                    async |state, ()| *state += 1,
                    (),
                )
                .cast()
                .now_or_never()
                .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn reentrant_wake() -> ErTest {
        let (inner, mut mailbox) = channel(2).unwrap();
        let handle = Handle::<usize>::new(inner);
        let waker = Waker::from(Arc::new(ReenterAdmission {
            handle: handle.clone(),
            called: AtomicBool::new(false),
        }));
        let mut receiver = Box::pin(mailbox.receiver.recv());

        assert!(
            receiver
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );

        call_async(
            &handle,
            AktorOperation {
                name: "test",
                caller: std::panic::Location::caller(),
            },
            async |state, ()| *state += 1,
            (),
        )
        .cast()
        .await;
        drop(receiver);

        let mut state: Box<dyn core::any::Any> = Box::new(0_usize);
        let mut hooks = CallHooks::NONE;

        for _ in 0..2 {
            mailbox
                .receiver
                .try_recv()
                .er_test()?
                .run(&mut state, &mut hooks)
                .await;
        }

        assert_eq!(state.downcast_ref::<usize>(), Some(&2));

        Ok(())
    }

    #[test]
    fn live_sessions() {
        let admission = Arc::new(Admission::new(|| {}));
        let closed = Arc::new(AtomicUsize::new(0));
        let mut sessions = Vec::new();

        for _ in 0..512 {
            let closed = closed.clone();
            let callback = Arc::new(move |phase: Phase| {
                if phase.is_closing() {
                    closed.fetch_add(1, Ordering::Relaxed);
                }
                true
            });

            admission.register_session(callback.clone());
            sessions.push(callback);
        }

        admission.shutdown();
        assert_eq!(closed.load(Ordering::Relaxed), sessions.len());
    }

    #[test]
    fn session_churn() {
        let admission = Admission::new(|| {});
        let bound = lock(&admission.state).prune_at;

        for _ in 0..1000 {
            admission.register_session(Arc::new(|_| true));
        }

        assert!(lock(&admission.state).sessions.len() <= bound);
    }

    #[test]
    fn session_registration() {
        let admission = Arc::new(Admission::new(|| {}));
        let closing = admission.clone();
        let closed = Arc::new(AtomicBool::new(false));
        let saw_close = closed.clone();

        admission.register_session(Arc::new(move |phase| {
            assert!(!closing.state.is_locked());

            match phase {
                Phase::Running => {
                    let closing = closing.clone();
                    std::thread::spawn(move || closing.shutdown())
                        .join()
                        .unwrap();
                }
                Phase::Closing => saw_close.store(true, Ordering::Relaxed),
            }
            true
        }));

        assert!(closed.load(Ordering::Relaxed));
    }
}
