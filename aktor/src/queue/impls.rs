use super::*;
use crate::message::{AktorStateError, AktorStateResult};
use crate::owner_tasks::External;
use crate::{AktorJob, AktorJobOutput, AktorOwnerTask};

use core::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

pub fn channel<M>(capacity: usize) -> AktorStateResult<(Arc<HandleInner<M>>, Mailbox<M>)> {
    if capacity == 0 {
        return Err(AktorStateError::ZeroCapacity);
    }

    if capacity > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(AktorStateError::CapacityTooLarge);
    }

    Ok(build(capacity))
}

/// One slot for a handle whose actor never launched, the caller closes it right away.
pub fn closed_channel<M>() -> (Arc<HandleInner<M>>, Mailbox<M>) {
    build(1)
}

fn build<M>(capacity: usize) -> (Arc<HandleInner<M>>, Mailbox<M>) {
    let admission = Arc::new(Admission::new(capacity));
    let (sender, receiver) = mailbox::channel(admission.permits.clone());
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
    pub fn spawn<O, E>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: AktorJob,
        from: JobFrom,
    ) -> AktorOwnerTask<O::Value, E>
    where
        O: AktorJobOutput<E> + 'static,
        E: Send + Sync + 'static,
        O::Value: Send + 'static,
    {
        External::spawn(&self.jobs, &self.admission, work, policy, from)
    }

    /// Finish what's queued, then stop.
    pub fn request_close(&self) {
        self.admission.close(|| self.sender.nudge());
    }
}

impl Admission {
    pub fn new(capacity: usize) -> Self {
        Self {
            lost: Default::default(),
            terminal: Default::default(),
            #[cfg(aktor_dedicated)]
            actor: Default::default(),
            permits: Arc::new(tokio::sync::Semaphore::new(capacity)),
            state: ReentrantMutex::new(RefCell::new(AdmissionState {
                phase: Phase::Running,
                refused: None,
                sessions: Vec::new(),
                prune_at: 64,
                callbacks: Default::default(),
                jobs: BTreeMap::new(),
                next_callback: 0,
                #[cfg(not(target_family = "wasm"))]
                stopping_callbacks: None,
            })),
            changed: watch::channel(()).0,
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

    pub fn watch(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    pub fn phase(&self) -> Phase {
        self.state.lock().borrow().phase
    }

    pub fn calls_closed(&self) -> bool {
        self.phase().is_closing()
    }

    pub fn admit<M>(
        &self,
        sender: &mailbox::Sender<M>,
        permit: mailbox::Permit<'_>,
        message: M,
    ) -> Result<(), M> {
        let lock = self.state.lock();

        if lock.borrow().phase.is_closing() {
            drop(lock);
            drop(permit);
            return Err(message);
        }

        let result = permit.commit(sender, message);

        drop(lock);

        match result {
            Ok(ready) => {
                ready.wake();
                Ok(())
            }
            Err((permit, message)) => {
                drop(permit);
                Err(message)
            }
        }
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub fn refused_call(&self) -> crate::message::ForwardError {
        let receipt = self.state.lock().borrow().refused.clone();
        crate::queue::forward((crate::delivery::RemoteOutcome::NotAdmitted, receipt))
    }

    pub fn admit_job(
        self: &Arc<Self>,
        job: &Arc<crate::owner_tasks::Shared>,
        from: JobFrom,
        push: impl FnOnce(JobPermit),
    ) -> JobAdmission {
        let lock = self.state.lock();
        let mut state = lock.borrow_mut();
        let runner_closing = match from {
            JobFrom::Member => false,
            #[cfg(aktor_dedicated)]
            JobFrom::Runner => self.runner_closing(),
        };
        if state.phase.is_closing() || self.permits.is_closed() || runner_closing {
            return JobAdmission::Closing;
        }

        let id = Arc::as_ptr(job) as usize;
        state.jobs.insert(id, job.clone());
        drop(state);

        push(JobPermit {
            admission: self.clone(),
            id,
        });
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
        let lock = self.state.lock();
        let state = lock.borrow();

        state
            .jobs
            .values()
            .filter(|job| policy.is_none_or(|policy| job.policy == policy))
            .cloned()
            .collect()
    }

    pub(crate) fn on_stop(&self, callback: Box<dyn FnOnce() + Send>) -> usize {
        {
            let lock = self.state.lock();
            let mut state = lock.borrow_mut();
            if !state.phase.is_closing() {
                let id = state.next_callback;
                state.next_callback += 1;
                state.callbacks.insert(id, callback);
                return id;
            }
        }
        callback();
        usize::MAX
    }

    pub(crate) fn unregister(&self, id: usize) {
        let callback = self.state.lock().borrow_mut().callbacks.remove(&id);
        drop(callback);
    }

    pub fn register_session(&self, callback: Arc<dyn Fn(Phase) -> bool + Send + Sync>) {
        let phase = {
            let lock = self.state.lock();
            let mut state = lock.borrow_mut();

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
            state.phase
        };

        callback(phase);
    }

    pub fn shutdown(self: &Arc<Self>) {
        self.close(|| {});
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.permits.is_closed()
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) async fn wait_callbacks(&self) -> std::io::Result<()> {
        let waiting = self.state.lock().borrow_mut().stopping_callbacks.take();
        if let Some(mut waiting) = waiting
            && let Some(error) = waiting.recv().await
        {
            return Err(error);
        }

        Ok(())
    }

    pub(crate) fn close(self: &Arc<Self>, nudge: impl FnOnce()) {
        #[cfg(not(target_family = "wasm"))]
        let mut callbacks = None;

        let previous = {
            let lock = self.state.lock();
            let mut state = lock.borrow_mut();
            if !state.phase.is_closing() {
                state.refused = self.lost.get().cloned();
                #[cfg(not(target_family = "wasm"))]
                if !state.callbacks.is_empty() {
                    let (running, waiting) = tokio::sync::mpsc::channel(1);
                    state.stopping_callbacks = Some(waiting);
                    callbacks = Some(running);
                }
            }
            core::mem::replace(&mut state.phase, Phase::Closing)
        };
        if previous.is_closing() {
            nudge();
            return;
        }

        let mut first = None;
        notify(&mut first, || self.permits.close());
        notify(&mut first, nudge);
        notify(&mut first, || self.changed.send_replace(()));
        for job in self.jobs(Some(AktorJob::DropAtStop)) {
            notify(&mut first, || job.stop());
        }
        #[cfg(not(target_family = "wasm"))]
        if let Some(callbacks) = callbacks {
            let admission = self.clone();
            let running = callbacks.clone();
            if let Err(error) = std::thread::Builder::new()
                .name("aktor stop callbacks".into())
                .spawn(move || {
                    admission.run_callbacks();
                    drop(running);
                })
            {
                drop(callbacks.try_send(error));
            }
        }
        #[cfg(target_family = "wasm")]
        self.run_callbacks();

        let callbacks: Vec<_> = {
            let lock = self.state.lock();
            let mut state = lock.borrow_mut();

            state.sessions.retain(|session| session.strong_count() != 0);
            state.sessions.iter().filter_map(Weak::upgrade).collect()
        };

        for callback in callbacks {
            notify(&mut first, || {
                callback(Phase::Closing);
            });
        }

        if let Some(payload) = first {
            resume_unwind(payload);
        }
    }

    fn run_callbacks(&self) {
        loop {
            let stop = self.state.lock().borrow_mut().callbacks.pop_first();
            match stop {
                Some((_, stop)) => stop(),
                None => return,
            }
        }
    }
}

fn notify(first: &mut Option<Box<dyn std::any::Any + Send>>, action: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(action)) {
        match first {
            Some(_) => crate::panic::dispose_secondary(payload),
            None => *first = Some(payload),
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
        self.admission
            .state
            .lock()
            .borrow_mut()
            .jobs
            .remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use er::*;

    struct AdmissionWake(Arc<Admission>);
    impl std::task::Wake for AdmissionWake {
        fn wake(self: Arc<Self>) {
            let admission = self.0.clone();

            assert!(
                std::thread::spawn(move || admission.state.try_lock().is_some())
                    .join()
                    .unwrap(),
                "receiver woke under the admission lock"
            );
        }
    }

    #[tokio::test]
    async fn notification_releases_admission() -> ErTest {
        use core::{
            future::Future,
            task::{Context, Waker},
        };

        let (inner, mut mailbox) = crate::queue::channel(1).unwrap();
        let handle = crate::listener::Handle::<usize>::new(inner);
        let waker = Waker::from(Arc::new(AdmissionWake(handle.inner.admission.clone())));
        let mut receiver = Box::pin(mailbox.receiver.recv());

        assert!(
            receiver
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );

        crate::message::call_async(
            &handle,
            crate::operation::Operation {
                name: "test",
                caller: std::panic::Location::caller(),
            },
            async |_, ()| (),
            (),
        )
        .cast()
        .await;
        drop(receiver);
        mailbox.receiver.try_recv().er_test()?.run(&mut 0).await;

        Ok(())
    }

    #[test]
    fn live_sessions() -> ErTest {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let admission = Admission::new(1);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut sessions = Vec::new();

        for _ in 0..512 {
            let calls = calls.clone();
            let callback: Arc<dyn Fn(Phase) -> bool + Send + Sync> = Arc::new(move |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                true
            });

            admission.register_session(callback.clone());
            sessions.push(callback);
        }

        assert_eq!(calls.load(Ordering::Relaxed), 512);

        Ok(())
    }

    #[test]
    fn session_churn() -> ErTest {
        let admission = Admission::new(1);

        for _ in 0..1000 {
            let session = Arc::new(());
            let weak = Arc::downgrade(&session);

            admission.register_session(Arc::new(move |_| weak.upgrade().is_some()));
            drop(session);
        }

        assert_eq!(admission.state.lock().borrow().sessions.len(), 1);

        Ok(())
    }

    #[test]
    fn session_registration() -> ErTest {
        let admission = Arc::new(Admission::new(1));
        let observed = Arc::downgrade(&admission);

        admission.register_session(Arc::new(move |_| {
            let admission = observed.upgrade().unwrap();
            let other = admission.clone();

            assert!(
                std::thread::spawn(move || other.state.try_lock().is_some())
                    .join()
                    .unwrap()
            );
            true
        }));

        let entered = Arc::new(std::sync::Barrier::new(2));
        let resume = Arc::new(std::sync::Barrier::new(2));
        let registering = admission.clone();
        let callback_entered = entered.clone();
        let callback_resume = resume.clone();
        let observed = Arc::downgrade(&admission);
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_close = closed.clone();

        let registration = std::thread::spawn(move || {
            registering.register_session(Arc::new(move |phase| {
                if !phase.is_closing() {
                    callback_entered.wait();
                    callback_resume.wait();
                }

                let current = observed.upgrade().unwrap().phase();

                saw_close.store(current.is_closing(), std::sync::atomic::Ordering::SeqCst);
                true
            }));
        });

        entered.wait();
        admission.shutdown();
        resume.wait();
        registration.join().unwrap();
        assert!(closed.load(std::sync::atomic::Ordering::SeqCst));

        Ok(())
    }
}
