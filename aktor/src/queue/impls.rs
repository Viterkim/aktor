use super::*;
use crate::lock::lock;
use crate::panic::catch;
use crate::room::trim;
use crate::waker::{Payload, report_waker_panic, wake_all, with_panic_handler};
use crate::{AktorAnswer, AktorAtStop, AktorOutput};
#[cfg(not(target_family = "wasm"))]
use crate::{AktorFailureInput, AktorFailureSource, AktorPhase};
use core::future::Future;
#[cfg(any(test, not(target_family = "wasm")))]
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
    ) -> AktorAnswer<O::Value, O::Err>
    where
        O: AktorOutput<Form> + 'static,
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
                sessions_ended: 0,
                jobs: Slab::new(),
                jobs_closed: false,
            }),
            stop: Default::default(),
            #[cfg(not(target_family = "wasm"))]
            callbacks_finished: Default::default(),
        }
    }

    #[cold]
    pub fn caught(&self, payload: Payload) {
        match self.owner.get() {
            Some(owner) => owner.caught(payload),
            None => report_waker_panic(payload),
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

    pub fn calls_closed(&self) -> bool {
        self.stop.is_stopping()
    }

    #[cfg(aktor_remote)]
    pub fn refused_call(&self) -> crate::message::ForwardError {
        let receipt = lock(&self.state).refused.clone();
        forward((AktorDeliveryOutcome::NeverRan, receipt))
    }

    pub fn admit_job<F: FnOnce(JobPermit)>(
        self: &Arc<Self>,
        job: &Arc<Shared>,
        from: JobFrom,
        push: F,
    ) -> JobAdmission<F> {
        let mut state = lock(&self.state);
        let runner_closing = match from {
            JobFrom::Member => false,
            #[cfg(aktor_threads)]
            JobFrom::Runner => self.runner().is_some_and(|(group, _)| group.is_stopping()),
        };
        let reject = match job.rules.at_stop {
            AktorAtStop::MustStart | AktorAtStop::MustFinish => state.jobs_closed,
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => {
                state.jobs_closed || self.is_closed() || runner_closing
            }
        };
        if reject {
            return JobAdmission::Closing(push);
        }

        if self.calls_closed() {
            job.mark_stopping(self.owner.get().map(Arc::as_ref));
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

    pub fn close_jobs_if_idle(&self) -> bool {
        let mut state = lock(&self.state);
        state.jobs_closed |= state.jobs.is_empty();
        state.jobs_closed
    }

    pub fn refuse_jobs(&self) {
        lock(&self.state).jobs_closed = true;
    }

    pub(crate) fn cut_jobs(&self, owner: &Arc<JobOwner>) {
        self.refuse_jobs();
        for job in self.jobs() {
            job.cut(owner);
        }
    }

    pub fn jobs(&self) -> Vec<Arc<Shared>> {
        let state = lock(&self.state);
        state.jobs.iter().map(|(_, job)| job.clone()).collect()
    }

    pub fn register_session(&self, callback: Arc<dyn Fn(Phase) + Send + Sync>) {
        let phase = {
            let mut state = lock(&self.state);

            state.sessions.push(Arc::downgrade(&callback));

            if self.calls_closed() {
                Phase::Closing
            } else {
                Phase::Running
            }
        };

        callback(phase);
    }

    pub fn session_ended(&self) {
        let mut state = lock(&self.state);
        state.sessions_ended += 1;

        if state.sessions_ended > state.sessions.len() / 2 {
            state.sessions.retain(|session| session.strong_count() != 0);
            trim(&mut state.sessions);
            state.sessions_ended = 0;
        }
    }

    pub fn shutdown(self: &Arc<Self>) {
        self.close(&|| {});
        #[cfg(target_family = "wasm")]
        self.run_callbacks();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.stop.is_stopping() || self.receiver_closed.load(Ordering::Acquire)
    }

    #[cfg(not(target_family = "wasm"))]
    pub fn callbacks_pending(&self) -> bool {
        self.stop.is_stopping() && !self.callbacks_finished.is_stopping()
    }

    #[cfg(not(target_family = "wasm"))]
    pub async fn callbacks_done(&self) {
        if self.stop.is_stopping() {
            self.callbacks_finished.stopped().await;
        }
    }

    pub(crate) fn close(self: &Arc<Self>, nudge: &dyn Fn()) {
        let wakers = {
            let mut state = lock(&self.state);

            // Mark jobs stopped first or a `CanBeCut` job can resume from `stopped()` before it's cut.
            for (_, job) in &state.jobs {
                match job.rules.at_stop {
                    AktorAtStop::CanBeCut | AktorAtStop::CantStop => job.stop(None),
                    AktorAtStop::MustStart | AktorAtStop::MustFinish => job.mark_stopping(None),
                }
            }

            let wakers = self.stop.close();
            if wakers.is_some() {
                state.refused = self.lost.get().cloned();
            }
            wakers
        };

        if wakers.is_some()
            && let Some(owner) = self.owner.get()
        {
            owner.kill.mark_actor_stopping();
        }

        nudge();
        let Some(wakers) = wakers else {
            return;
        };

        wake_all(wakers, |payload| self.caught(payload));
        for job in self.jobs() {
            match job.rules.at_stop {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => job.stop(self.owner.get()),
                AktorAtStop::MustStart => {
                    if let Some(owner) = self.owner.get() {
                        job.wake_task(owner);
                    }
                }
                AktorAtStop::MustFinish => {}
            }
        }
        #[cfg(not(target_family = "wasm"))]
        self.start_callbacks();
        self.notify_sessions(Phase::Closing);
    }

    pub fn notify_sessions(&self, phase: Phase) {
        let callbacks: Vec<_> = {
            let mut state = lock(&self.state);

            state.sessions.retain(|session| session.strong_count() != 0);
            state.sessions.iter().filter_map(Weak::upgrade).collect()
        };

        for callback in callbacks {
            if let Err(payload) = catch(|| callback(phase)) {
                self.caught(payload);
            }
        }
    }

    #[cfg(not(target_family = "wasm"))]
    fn start_callbacks(self: &Arc<Self>) {
        if !self.stop.has_callbacks() {
            self.callbacks_finished
                .raise(|payload| self.caught(payload));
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
            admission
                .callbacks_finished
                .raise(|payload| admission.caught(payload));
        });
        if let Err(error) = started {
            self.callbacks_failed(|source| er_new!(source, error));
            self.run_callbacks();
            self.callbacks_finished
                .raise(|payload| self.caught(payload));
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

        with_panic_handler(move |payload| admission.caught(payload), run);
    }
}

impl Drop for JobPermit {
    fn drop(&mut self) {
        let mut state = lock(&self.admission.state);
        let job = state.jobs.try_remove(self.id);
        // Compacting the slab would change the ids other permits use to remove their jobs.
        if state.jobs.is_empty() && state.jobs.capacity() > 64 {
            state.jobs = Slab::new();
        }
        drop(state);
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
                Phase::Closing | Phase::Abandoned => {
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

        for _ in 0..1000 {
            admission.register_session(Arc::new(|_| {}));
            admission.session_ended();
        }

        assert!(lock(&admission.state).sessions.len() <= 1);
    }

    #[test]
    fn session_registration() {
        let admission = Arc::new(Admission::new());
        let closing = admission.clone();
        let closed = Arc::new(AtomicBool::new(false));
        let notified = closed.clone();

        admission.register_session(Arc::new(move |phase| {
            assert!(!closing.state.is_locked());

            match phase {
                Phase::Running => {
                    let closing = closing.clone();
                    std::thread::spawn(move || closing.shutdown())
                        .join()
                        .unwrap();
                }
                Phase::Closing | Phase::Abandoned => notified.store(true, Ordering::Relaxed),
            }
        }));

        assert!(closed.load(Ordering::Relaxed));
    }
}
