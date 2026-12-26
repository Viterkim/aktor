use super::*;
#[cfg(not(target_family = "wasm"))]
use crate::AktorFailureSource;
use crate::lock::lock;
use crate::owner_tasks::External;
use crate::panic::catch;
use crate::waker::{Payload, at_hand, heard_by, wake_all};
use crate::{AktorAtStop, AktorFailureInput, AktorJobOutput, AktorJobReceipt, AktorPhase};

use core::future::Future;
use er::*;
use std::sync::atomic::Ordering;

pub fn channel<M: Send + 'static>(capacity: usize) -> (Arc<HandleInner<M>>, Mailbox<M>) {
    let (sender, receiver, admission) = mailbox::channel(capacity);
    let (finished, waiting) = watch::channel(false);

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
        policy: AktorAtStop,
        from: JobFrom,
    ) -> AktorJobReceipt<O::Value, O::Err>
    where
        O: AktorJobOutput<Form> + 'static,
        O::Err: Send + 'static,
        O::Value: Send + 'static,
    {
        External::spawn(&self.jobs, &self.admission, work, policy, from)
    }

    pub fn request_close(&self) {
        self.admission.close(&|| self.sender.nudge());
    }
}

impl Admission {
    pub fn name(&self) -> &str {
        self.owner.get().map_or("", |owner| &owner.name)
    }

    pub fn new() -> Self {
        Self {
            owner: Default::default(),
            lost: Default::default(),
            terminal: Default::default(),
            receiver_closed: false.into(),
            state: Mutex::new(AdmissionState {
                refused: None,
                sessions: Vec::new(),
                prune_at: 64,
                jobs: Slab::new(),
                jobs_over: false,
            }),
            stop: Default::default(),
            #[cfg(not(target_family = "wasm"))]
            called: Default::default(),
        }
    }

    #[cold]
    pub fn caught(&self, payload: Payload) {
        match self.owner.get() {
            Some(owner) => owner.caught(payload),
            None => at_hand(payload),
        }
    }

    #[cfg(aktor_threads)]
    pub fn home(&self) -> (crate::ActorId, Option<String>) {
        let owner = self
            .owner
            .get()
            .unwrap_or_else(|| crate::message::consumed());
        (owner.kill.actor_id(), Some(owner.name.clone()))
    }

    #[cfg(aktor_threads)]
    pub fn runner(&self) -> Option<(&crate::AktorKillSwitch, &str)> {
        self.owner
            .get()
            .filter(|owner| owner.in_runner)
            .map(|owner| (&owner.kill, owner.name.as_str()))
    }

    #[cfg(aktor_threads)]
    pub fn runner_closing(&self) -> bool {
        self.runner().is_some_and(|(group, _)| group.is_stopping())
    }

    pub fn calls_closed(&self) -> bool {
        self.stop.is_stopping()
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

        ready.wake(self);
        Ok(())
    }

    #[cfg(aktor_remote)]
    pub fn refused_call(&self) -> crate::message::ForwardError {
        let receipt = lock(&self.state).refused.clone();
        crate::queue::forward((crate::delivery::AktorDeliveryOutcome::NeverRan, receipt))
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
            #[cfg(aktor_threads)]
            JobFrom::Runner => self.runner_closing(),
        };
        let too_late = match job.policy {
            AktorAtStop::MustFinish => state.jobs_over,
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => {
                state.jobs_over || self.is_closed() || runner_closing
            }
        };
        if too_late {
            return JobAdmission::Closing(push);
        }

        let id = state.jobs.insert(job.clone());
        push(JobPermit {
            admission: self.clone(),
            id,
        });
        drop(state);
        JobAdmission::Queued
    }

    pub fn has_jobs(&self) -> bool {
        !lock(&self.state).jobs.is_empty()
    }

    /// This looks like a getter, but once it says true no new job gets in.
    pub fn jobs_over(&self) -> bool {
        let mut state = lock(&self.state);
        state.jobs_over |= state.jobs.is_empty();
        state.jobs_over
    }

    pub fn refuse_jobs(&self) {
        lock(&self.state).jobs_over = true;
    }

    pub(crate) fn cut_jobs(&self, owner: &crate::owner_tasks::JobOwner, last_cut: bool) {
        if last_cut {
            self.refuse_jobs();
        }
        for job in self.jobs() {
            match job.policy {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => {}
                AktorAtStop::MustFinish => job.cut(owner),
            }
            if last_cut {
                job.abandon(owner);
            }
        }
    }

    pub fn jobs(&self) -> Vec<Arc<crate::owner_tasks::Shared>> {
        let state = lock(&self.state);

        state.jobs.iter().map(|(_, job)| job.clone()).collect()
    }

    pub fn register_session(&self, callback: Arc<dyn Fn(Phase) + Send + Sync>) {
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

            if self.calls_closed() {
                Phase::Closing
            } else {
                Phase::Running
            }
        };

        callback(phase);
    }

    pub fn left_behind(&self) {
        let sessions: Vec<_> = {
            let state = lock(&self.state);
            state.sessions.iter().filter_map(Weak::upgrade).collect()
        };

        for session in sessions {
            session(Phase::LeftBehind);
        }
    }

    pub fn shutdown(self: &Arc<Self>) {
        self.close(&|| {});
        // In the browser the callbacks can hold JS objects, so they only run here, on the actor's own thread.
        #[cfg(target_family = "wasm")]
        self.run_callbacks();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.stop.is_stopping() || self.receiver_closed.load(Ordering::Acquire)
    }

    #[cfg(not(target_family = "wasm"))]
    pub fn runs_callbacks(&self) -> bool {
        self.stop.is_stopping() && !self.called.is_stopping()
    }

    /// An actor that never got its thread was never closed, so nothing raises `called` and waiting would hang.
    #[cfg(not(target_family = "wasm"))]
    pub async fn callbacks_done(&self) {
        if self.stop.is_stopping() {
            self.called.stopped().await;
        }
    }

    pub(crate) fn close(self: &Arc<Self>, nudge: &dyn Fn()) {
        let stop_waits = {
            let mut state = lock(&self.state);

            // The jobs hear the stop before anybody else sees it. Otherwise a `Drop` job that waits for the stop
            // can go on when its thread is quick.
            for (_, job) in &state.jobs {
                match job.policy {
                    AktorAtStop::CanBeCut | AktorAtStop::CantStop => job.stop(None),
                    AktorAtStop::MustFinish => {}
                }
            }
            let waits = self.stop.close();
            if waits.is_some() {
                state.refused = self.lost.get().cloned();
            }
            waits
        };

        nudge();
        let Some(stop_waits) = stop_waits else {
            return;
        };

        wake_all(stop_waits, |payload| self.caught(payload));
        for job in self.jobs() {
            match job.policy {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => job.stop(self.owner.get()),
                AktorAtStop::MustFinish => {}
            }
        }
        #[cfg(not(target_family = "wasm"))]
        self.start_callbacks();
        let callbacks: Vec<_> = {
            let mut state = lock(&self.state);

            state.sessions.retain(|session| session.strong_count() != 0);
            state.sessions.iter().filter_map(Weak::upgrade).collect()
        };

        // A callback can drop the last handle of a `latest()` and the user's input with it, and that can panic.
        for callback in callbacks {
            if let Err(payload) = catch(|| callback(Phase::Closing)) {
                self.caught(payload);
            }
        }
    }

    #[cfg(not(target_family = "wasm"))]
    fn start_callbacks(self: &Arc<Self>) {
        if !self.stop.has_callbacks() {
            self.called.raise(|payload| self.caught(payload));
            return;
        }

        let admission = self.clone();
        let started = crate::group::start_reaper(move || {
            let callbacks = admission.clone();
            let thread = std::thread::Builder::new()
                .name("aktor stop callbacks".into())
                .spawn(move || callbacks.run_callbacks());

            match thread.map(std::thread::JoinHandle::join) {
                Ok(Ok(())) => {}
                Ok(Err(payload)) => admission.caught(payload),
                Err(error) => {
                    admission.callbacks_failed(|source| er_new!(source, error));
                    admission.run_callbacks();
                }
            }
            admission.called.raise(|payload| admission.caught(payload));
        });
        if let Err(error) = started {
            self.callbacks_failed(|source| er_new!(source, error));
            self.run_callbacks();
            self.called.raise(|payload| self.caught(payload));
        }
    }

    #[cfg(not(target_family = "wasm"))]
    fn callbacks_failed(
        &self,
        failure: impl FnOnce(AktorFailureSource<()>) -> ErTree<AktorFailureSource<()>>,
    ) {
        if let Some(owner) = self.owner.get() {
            let failure = failure(owner.source(AktorPhase::Background));
            owner.kill.fail(AktorFailureInput::from_tree(failure));
        }
    }

    fn run_callbacks(self: &Arc<Self>) {
        let admission = self.clone();
        let run = || {
            while let Some(stop) = self.stop.next_callback() {
                stop();
            }
        };

        heard_by(move |payload| admission.caught(payload), run);
    }
}

impl Drop for JobPermit {
    fn drop(&mut self) {
        let job = lock(&self.admission.state).jobs.try_remove(self.id);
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

                let call = call_async(
                    &self.handle,
                    AktorOperation {
                        name: "test",
                        caller: std::panic::Location::caller(),
                    },
                    async |state, ()| *state += 1,
                    (),
                );
                drop(call.push());
            }
        }
    }

    #[tokio::test]
    async fn reentrant_wake() -> ErTest {
        let (inner, mut mailbox) = channel(2);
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

        let call = call_async(
            &handle,
            AktorOperation {
                name: "test",
                caller: std::panic::Location::caller(),
            },
            async |state, ()| *state += 1,
            (),
        );
        drop(call.push());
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
        let admission = Arc::new(Admission::new());
        let closed = Arc::new(AtomicUsize::new(0));
        let mut sessions = Vec::new();

        for _ in 0..512 {
            let closed = closed.clone();
            let callback = Arc::new(move |phase: Phase| match phase {
                Phase::Running => {}
                Phase::Closing | Phase::LeftBehind => {
                    closed.fetch_add(1, Ordering::Relaxed);
                }
            });

            admission.register_session(callback.clone());
            sessions.push(callback);
        }

        admission.shutdown();
        assert_eq!(closed.load(Ordering::Relaxed), sessions.len());
    }

    #[test]
    fn session_churn() {
        let admission = Admission::new();
        let bound = lock(&admission.state).prune_at;

        for _ in 0..1000 {
            admission.register_session(Arc::new(|_| {}));
        }

        assert!(lock(&admission.state).sessions.len() <= bound);
    }

    #[test]
    fn session_registration() {
        let admission = Arc::new(Admission::new());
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
                Phase::Closing | Phase::LeftBehind => saw_close.store(true, Ordering::Relaxed),
            }
        }));

        assert!(closed.load(Ordering::Relaxed));
    }
}
