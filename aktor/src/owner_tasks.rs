mod impls;
mod stopping;
pub use stopping::{NativeStopGuard, NativeStopping};

use crate::AktorFailureInput;
#[cfg(aktor_dedicated)]
use crate::executor::{poll_job, poll_set};
use crate::lock::{Mutex, lock};
use crate::message::consumed;
use crate::panic::{catch, dispose_with, each, panics_in};
use crate::queue::{Admission, JobAdmission, JobFrom, JobPermit};
use crate::quit::AktorStop;
use crate::report::{DidntFinish, JobBroke, JobCut, JobGone, NOBODY_STOPPED, Told, text};
use crate::room::trim;
use crate::stopping::{SendCallback, StopFlag};
use crate::turn::{Turn, poll_turn};
use crate::types::{
    JobRules,
    output::{JobFailed, ReturnedErr, returned},
};
use crate::waker::{Payload, StoredWaker, report_waker_panic, wake_atomic, wake_current};
use crate::{
    AktorAtStop, AktorIfItEnds, AktorInstant, AktorOutput, AktorPhase, AktorWentError, Delivery,
};
use alloc::{boxed::Box, task::Wake, vec::Vec};
use core::{
    convert::Infallible,
    future::{Future, poll_fn},
    mem::ManuallyDrop,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context as TaskContext, Poll, Waker},
};
use er::*;
use futures_util::{StreamExt, stream::FuturesUnordered, task::AtomicWaker};
use std::{cell::Cell, sync::Arc, thread};

#[cfg(aktor_threads)]
pub type LocalWork = Pin<Box<dyn Future<Output = ()>>>;
#[cfg(all(aktor_task, not(target_family = "wasm")))]
pub type SendWork = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(all(feature = "bevy", target_family = "wasm"))]
pub struct SendWork(Pin<Box<dyn Future<Output = ()>>>);
#[cfg(all(feature = "bevy", target_family = "wasm"))]
impl Future for SendWork {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.0.as_mut().poll(cx)
    }
}

std::thread_local! {
    // Without ManuallyDrop every access checks whether the destructor is registered.
    static ACTIVE: Cell<Option<ManuallyDrop<Active>>> = const { Cell::new(None) };
    static POLLING: Cell<bool> = const { Cell::new(false) };
}

fn set_active(active: Option<Active>) -> Option<Active> {
    ACTIVE
        .replace(active.map(ManuallyDrop::new))
        .map(ManuallyDrop::into_inner)
}

fn with_active<T>(read: impl FnOnce(Option<&Active>) -> T) -> T {
    let active = ACTIVE.take();
    let result = read(active.as_deref());

    ACTIVE.set(active);
    result
}

#[derive(Clone)]
pub(crate) enum Active {
    #[cfg(aktor_threads)]
    Local(Arc<Context<LocalWork>>),
    #[cfg(aktor_task)]
    Send(Arc<Context<SendWork>>),
}

pub(crate) trait Work: Future<Output = ()> + Unpin + Sized + 'static {
    const DEDICATED_THREAD: bool;

    #[cfg(not(target_family = "wasm"))]
    fn boxed(work: impl Future<Output = ()> + Send + 'static) -> Self;
    #[cfg(target_family = "wasm")]
    fn boxed(work: impl Future<Output = ()> + 'static) -> Self;

    fn active(context: Arc<Context<Self>>) -> Active;
    fn context(active: Active) -> Option<Arc<Context<Self>>>;
}
#[cfg(aktor_threads)]
impl Work for LocalWork {
    const DEDICATED_THREAD: bool = true;

    #[cfg(not(target_family = "wasm"))]
    fn boxed(work: impl Future<Output = ()> + Send + 'static) -> Self {
        Box::pin(work)
    }

    #[cfg(target_family = "wasm")]
    fn boxed(work: impl Future<Output = ()> + 'static) -> Self {
        Box::pin(work)
    }

    fn active(context: Arc<Context<Self>>) -> Active {
        Active::Local(context)
    }

    fn context(active: Active) -> Option<Arc<Context<Self>>> {
        match active {
            Active::Local(context) => Some(context),
            #[cfg(aktor_task)]
            Active::Send(_) => None,
        }
    }
}
#[cfg(aktor_task)]
impl Work for SendWork {
    const DEDICATED_THREAD: bool = false;

    #[cfg(not(target_family = "wasm"))]
    fn boxed(work: impl Future<Output = ()> + Send + 'static) -> Self {
        Box::pin(work)
    }

    #[cfg(target_family = "wasm")]
    fn boxed(work: impl Future<Output = ()> + 'static) -> Self {
        Self(Box::pin(work))
    }

    fn active(context: Arc<Context<Self>>) -> Active {
        Active::Send(context)
    }

    fn context(active: Active) -> Option<Arc<Context<Self>>> {
        match active {
            Active::Send(context) => Some(context),
            #[cfg(aktor_threads)]
            Active::Local(_) => None,
        }
    }
}

pub(crate) struct Context<W> {
    owner: Arc<JobOwner>,
    admission: Arc<Admission>,
    pending: AtomicBool,
    inbox: Mutex<Vec<Tracked<W>>>,
}

pub(crate) struct JobOwner {
    pub starting: AtomicBool,
    #[cfg(aktor_browser_threads)]
    pub in_turn: AtomicBool,
    pub admission: std::sync::Weak<Admission>,
    pub name: String,
    pub kind: crate::AktorExecution,
    pub kill: crate::AktorKillSwitch,
    #[cfg(aktor_threads)]
    pub in_runner: bool,
}
impl JobOwner {
    pub fn source(&self, phase: AktorPhase) -> crate::AktorFailureSource<()> {
        crate::AktorFailureSource::actor((), self.name.clone(), self.kind, phase)
    }

    fn failed(&self, failure: ErTree<crate::AktorFailureSource<()>>) -> Delivery {
        self.record(AktorFailureInput::from_tree(failure))
    }

    fn record(&self, failure: AktorFailureInput) -> Delivery {
        self.kill
            .record_failure(failure, self.starting.load(Ordering::Acquire), |_| {})
    }

    fn job_failed(&self, job: &Shared, failure: AktorFailureInput) -> Told {
        let rules = job.rules;
        let counts = rules.failure_counts(self.kill.is_closing());
        if counts || failure.uncounted.is_some() {
            return Told::Recorded(self.record_job(failure));
        }

        Told::unread(self.name.clone(), rules.caller, failure)
    }

    fn job_done(&self, rules: JobRules) {
        if self.kill.is_closing() {
            return;
        }

        match rules.if_it_ends {
            AktorIfItEnds::OwnerGoesOn => {}
            AktorIfItEnds::OwnerCloses => self.kill.retire_self(),
            AktorIfItEnds::OwnerFails => {
                let failure = er_new!(self.source(AktorPhase::Background), NOBODY_STOPPED);
                self.record_job(AktorFailureInput::from_tree(failure.er_at(rules.caller)));
            }
        }
    }

    fn record_job(&self, failure: AktorFailureInput) -> Delivery {
        if self.starting.load(Ordering::Acquire) {
            return self.record(failure);
        }
        self.kill.work_failed(failure)
    }

    fn job_panicked(
        &self,
        job: &Shared,
        phase: AktorPhase,
        payload: Payload,
        mut tell: impl FnMut(Told),
    ) {
        self.each_panic(phase, payload, Some(job.rules.caller), |failure| {
            tell(self.job_failed(job, AktorFailureInput::from_tree(failure)));
        });
    }

    fn tell_unread(&self, result: JobResult) {
        match result {
            JobResult::Failed(told) | JobResult::Broke(_, told) => self.tell_app(told),
            JobResult::Running
            | JobResult::Returned
            | JobResult::Cutting
            | JobResult::Stopped
            | JobResult::StillRunning
            | JobResult::Taken => {}
        }
    }

    fn tell_app(&self, told: Told) {
        match told {
            Told::Unread { failure, report } => self.kill.report_failure((failure, report)),
            Told::Recorded(_) => {}
        }
    }

    fn refused(&self, caller: &'static core::panic::Location<'static>) {
        let failure = er_new!(self.source(AktorPhase::Background), JobGone::Refused);
        self.failed(failure.er_at(caller));
    }

    #[cold]
    pub fn caught(&self, payload: Payload) {
        self.unwinding(payload, None);
    }

    pub fn unwinding(
        &self,
        payload: Payload,
        spawned_at: Option<ErSrcLocation>,
    ) -> Option<Delivery> {
        self.panicked(AktorPhase::Drop, payload, spawned_at)
    }

    fn panicked(
        &self,
        phase: AktorPhase,
        payload: Payload,
        spawned_at: Option<ErSrcLocation>,
    ) -> Option<Delivery> {
        let mut first = None;
        self.each_panic(phase, payload, spawned_at, |failure| {
            let delivery = self.failed(failure);
            first.get_or_insert(delivery);
        });

        first
    }

    fn each_panic(
        &self,
        phase: AktorPhase,
        payload: Payload,
        spawned_at: Option<ErSrcLocation>,
        mut tell: impl FnMut(ErTree<crate::AktorFailureSource<()>>),
    ) {
        let mut phase = Some(phase);

        each(payload, |payload, _| {
            let mut save = |payload: &Payload| {
                let source = self.source(phase.take().unwrap_or(AktorPhase::Drop));
                let failure = er_new!(source, panics_in(payload));
                tell(match spawned_at {
                    Some(caller) => failure.er_at(caller),
                    None => failure,
                });
            };

            save(&payload);
            dispose_with(payload, save);
        });
    }
}

pub(crate) struct JobAnswer<T, E> {
    shared: Arc<Shared>,
    output: Arc<Mutex<JobOutput<T, E>>>,
    owner: Option<Arc<JobOwner>>,
    waiting: Option<usize>,
    taken: bool,
}

struct JobOutput<T, E> {
    value: Option<T>,
    error: Option<(E, String)>,
}

pub(crate) struct Shared {
    pub(crate) rules: JobRules,
    result: Mutex<JobResult>,
    // Only update `unanswered` while holding the `result` lock.
    unanswered: AtomicBool,
    stopping: Mutex<Option<AktorInstant>>,
    aborted: AtomicBool,
    started: AtomicBool,
    dropping: AtomicBool,
    finished: AtomicBool,
    task: AtomicWaker,
    ready: StopFlag<SendCallback>,
}

enum JobResult {
    Running,
    Returned,
    Cutting,
    Stopped,
    StillRunning,
    Failed(Told),
    Broke(JobBroke, Told),
    Taken,
}

struct Tracked<W> {
    owner: Arc<JobOwner>,
    work: Option<W>,
    shared: Arc<Shared>,
    permit: Option<JobPermit>,
}

pin_project_lite::pin_project! {
    struct Job<F, Save> {
        #[pin]
        work: F,
        save: Option<Save>,
    }
}
impl<F: Future, Save: FnOnce(F::Output)> Future for Job<F, Save> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        let this = self.project();
        let value = core::task::ready!(this.work.poll(cx));

        // Leave the future for Tracked::drop to catch a panic in its destructor.
        let Some(save) = this.save.take() else {
            consumed()
        };
        save(value);
        Poll::Ready(())
    }
}

type ExternalWork = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) struct External {
    inbox: Mutex<ExternalInbox>,
    pending: AtomicBool,
    #[cfg(aktor_browser_threads)]
    polling: AtomicBool,
}

#[derive(Default)]
struct ExternalInbox {
    jobs: Vec<Tracked<ExternalWork>>,
    wake: std::sync::Weak<JobWake>,
}

struct JobWake {
    waker: StoredWaker,
    owner: Arc<JobOwner>,
}
impl Wake for JobWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.waker.wake_by_ref(|payload| self.owner.caught(payload));
    }
}

enum Running<W> {
    Inside(Tracked<W>, Turn),
    Outside(Tracked<ExternalWork>, Turn),
}
impl<W> Running<W> {
    fn shared(&self) -> &Shared {
        match self {
            Self::Inside(job, _) => &job.shared,
            Self::Outside(job, _) => &job.shared,
        }
    }

    fn waiting_on_call(&self) -> bool {
        match self {
            Self::Inside(_, turn) | Self::Outside(_, turn) => turn.waiting().is_some(),
        }
    }
}
impl<W: Work> Future for Running<W> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        #[cfg(aktor_dedicated)]
        let waker = cx.waker();
        let poll = || match self.get_mut() {
            Self::Inside(job, turn) => job.poll(cx, turn),
            Self::Outside(job, turn) => job.poll(cx, turn),
        };

        #[cfg(aktor_dedicated)]
        let poll = || poll_job(waker, poll);
        poll()
    }
}

pub struct Spawned<W: Work> {
    running: Option<FuturesUnordered<Running<W>>>,
    external: Arc<External>,
    wake: Option<(Arc<JobWake>, Waker)>,
    context: Arc<Context<W>>,
}

pin_project_lite::pin_project! {
    pub(crate) struct Scoped<W: Work, F> {
        context: Option<Arc<Context<W>>>,
        context_installed: bool,
        #[pin]
        future: Option<F>,
    }
    impl<W: Work, F> PinnedDrop for Scoped<W, F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            let context = if *this.context_installed {
                set_active(None).and_then(W::context)
            } else {
                this.context.take()
            };
            let Some(context) = context else {
                return;
            };

            let _visible = ActorContextGuard::enter(Some(context.clone()));
            let _polling = Polling(POLLING.replace(true));

            context.admission.refuse_jobs();
            context.admission.shutdown();
            this.future.set(None);
        }
    }
}

/// Run a job alongside this actor's calls. The actor waits for `MustFinish` jobs before `end`.
/// You can start one in `end` itself and it shares the same shutdown deadline.
/// Panics outside a running actor.
#[track_caller]
pub fn aktor_spawn<O, Form>(
    work: impl Future<Output = O> + Send + 'static,
    at_stop: AktorAtStop,
    if_it_ends: AktorIfItEnds,
) where
    Form: 'static,
    O: AktorOutput<Form> + 'static,
    O::Err: 'static,
    O::Value: 'static,
{
    let rules = JobRules {
        at_stop,
        if_it_ends,
        caller: core::panic::Location::caller(),
    };

    #[cfg(feature = "local")]
    if let Some(jobs) = crate::stopping::local_jobs() {
        return jobs.spawn(work, rules);
    }

    match with_active(|active| active.cloned()) {
        #[cfg(aktor_threads)]
        Some(Active::Local(context)) if POLLING.get() => {
            return context.spawn(work, rules);
        }
        #[cfg(aktor_threads)]
        Some(Active::Local(_)) => {}
        #[cfg(aktor_task)]
        Some(Active::Send(context)) => {
            return context.spawn(work, rules);
        }
        None => {}
    }

    panic!("aktor_spawn needs a running actor")
}

/// Like `aktor_spawn`, but the future can hold thread local state.
/// Panics unless you're in an actor on a dedicated thread.
#[cfg(aktor_threads)]
#[track_caller]
pub fn aktor_spawn_local<O, Form>(
    work: impl Future<Output = O> + 'static,
    at_stop: AktorAtStop,
    if_it_ends: AktorIfItEnds,
) where
    Form: 'static,
    O: AktorOutput<Form> + 'static,
    O::Err: 'static,
    O::Value: 'static,
{
    if let Some(Active::Local(context)) = with_active(|active| active.cloned())
        && POLLING.get()
    {
        let rules = JobRules {
            at_stop,
            if_it_ends,
            caller: core::panic::Location::caller(),
        };
        return context.spawn(work, rules);
    }

    panic!("aktor_spawn_local needs a running actor on a dedicated thread")
}

pub fn unwinding(payload: Payload, caller: Option<&'static core::panic::Location<'static>>) {
    #[cfg(aktor_works)]
    if let Some(work) = crate::work::Work::current() {
        let failure = er_new!(
            work.source(crate::AktorAt::Drop),
            crate::panic::panic_report(payload)
        );
        return work.report_failure(failure.er_at(caller.unwrap_or(work.caller)));
    }

    match native_stopping() {
        Some(active) => {
            active.owner.unwinding(payload, caller);
        }
        None => crate::panic::dispose_secondary(payload),
    }
}

pub fn suspend_actor() -> ActorContextGuard {
    ActorContextGuard {
        previous: set_active(None),
    }
}

pub fn in_actor() -> bool {
    with_active(|active| match active {
        #[cfg(aktor_threads)]
        Some(Active::Local(_)) => POLLING.get(),
        #[cfg(aktor_task)]
        Some(Active::Send(_)) => true,
        None => false,
    })
}

pub fn native_stopping() -> Option<NativeStopping> {
    with_active(|active| active.and_then(Active::stopping))
}

impl Active {
    fn stopping(&self) -> Option<NativeStopping> {
        match self {
            #[cfg(aktor_threads)]
            Self::Local(context) => POLLING.get().then(|| context.stopping()),
            #[cfg(aktor_task)]
            Self::Send(context) => Some(context.stopping()),
        }
    }
}

#[cfg(aktor_threads)]
pub fn inside_group(group: &crate::AktorKillSwitch) -> bool {
    with_active(|active| match active {
        Some(Active::Local(context)) => POLLING.get() && context.owner.kill.same_group(group),
        #[cfg(aktor_task)]
        Some(Active::Send(context)) => context.owner.kill.same_group(group),
        None => false,
    })
}

impl<W> Context<W> {
    fn stopping(&self) -> NativeStopping {
        NativeStopping::new(self.admission.clone(), self.owner.clone())
    }
}

#[cfg(any(aktor_threads, feature = "bevy"))]
macro_rules! inside_spawn {
    ($work:ty, $boxed:expr $(, $send:ident)?) => {
        impl Context<$work> {
            fn spawn<O, Form: 'static>(
                &self,
                work: impl Future<Output = O> $(+ $send)? + 'static,
                rules: JobRules,
            )
            where
                O: AktorOutput<Form> + 'static,
                O::Err: 'static,
                O::Value: 'static,
            {
                let shared = Arc::new(Shared::new(rules));

                match self.admission.admit_job(&shared, JobFrom::Member, |permit| {
                    let job = shared.run(work, self.owner.clone(), drop);
                    lock(&self.inbox).push(Tracked {
                        owner: self.owner.clone(),
                        shared: shared.clone(),
                        work: Some($boxed(job)),
                        permit: Some(permit),
                    });
                    self.pending.store(true, Ordering::Release);
                }) {
                    JobAdmission::Queued => shared.stop_if_closing(&self.owner),
                    JobAdmission::Closing(rejected) => {
                        match shared.rules.at_stop {
                            AktorAtStop::CanBeCut | AktorAtStop::CantStop => {}
                            AktorAtStop::MustStart | AktorAtStop::MustFinish => {
                                self.owner.refused(shared.rules.caller);
                            }
                        }

                        drop(rejected);
                    }
                }
            }
        }
    };
}
#[cfg(aktor_threads)]
inside_spawn!(LocalWork, Box::pin);
#[cfg(all(aktor_task, not(target_family = "wasm")))]
inside_spawn!(SendWork, Box::pin, Send);
#[cfg(all(feature = "bevy", target_family = "wasm"))]
inside_spawn!(SendWork, SendWork::boxed);

impl Shared {
    fn new(rules: JobRules) -> Self {
        Self {
            rules,
            result: Mutex::new(JobResult::Running),
            unanswered: AtomicBool::new(true),
            stopping: Mutex::new(None),
            aborted: AtomicBool::new(false),
            started: AtomicBool::new(false),
            dropping: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            task: AtomicWaker::new(),
            ready: StopFlag::default(),
        }
    }

    pub(crate) fn running(&self, name: &str) -> Option<crate::AktorRunning> {
        if self.finished.load(Ordering::Acquire) {
            return None;
        }

        let at = if self.dropping.load(Ordering::Relaxed) {
            crate::AktorAt::Drop
        } else if self.started.load(Ordering::Relaxed) {
            crate::AktorAt::Body
        } else {
            crate::AktorAt::Start
        };
        Some(crate::AktorRunning {
            name: name.into(),
            what: crate::AktorWhat::Job,
            line: Some(self.rules.caller),
            at,
            stopping: *lock(&self.stopping),
            at_stop: Some(self.rules.at_stop),
        })
    }

    fn fail(&self, owner: &JobOwner, failed: JobResult) {
        let late = {
            let mut result = lock(&self.result);
            let answers = matches!(*result, JobResult::Returned);

            match answers && !self.unanswered.load(Ordering::Relaxed) {
                true => core::mem::replace(&mut *result, failed),
                false => failed,
            }
        };

        owner.tell_unread(late);
    }

    fn refuse(&self, owner: &JobOwner) {
        self.mark_returned();
        self.dropped(owner, false);
        self.publish(owner);
    }

    fn dropped(&self, owner: &JobOwner, started: bool) {
        let asked = self.aborted.load(Ordering::Acquire);
        match JobBroke::dropped(self.rules.at_stop, started).filter(|_| !asked) {
            Some((broke, why)) => {
                let failure = er_new!(owner.source(AktorPhase::Background), why);
                let failure = AktorFailureInput::from_tree(failure.er_at(self.rules.caller));
                self.fail(
                    owner,
                    JobResult::Broke(broke, owner.job_failed(self, failure)),
                );
            }
            None => self.fail(owner, JobResult::Stopped),
        }
    }

    fn publish(&self, owner: &JobOwner) {
        self.ready.raise(|payload| {
            owner.unwinding(payload, Some(self.rules.caller));
        });
    }

    fn is_cuttable(&self) -> bool {
        match self.rules.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => true,
            AktorAtStop::MustStart | AktorAtStop::MustFinish => false,
        }
    }

    fn stop_if_closing(&self, owner: &Arc<JobOwner>) {
        if self.is_cuttable() && owner.kill.is_closing() {
            self.stop(Some(owner));
        }
    }

    pub fn stop_cuttable(&self, owner: &Arc<JobOwner>) {
        if self.is_cuttable() {
            self.stop(Some(owner));
        }
    }

    pub fn mark_stopping(&self, owner: Option<&JobOwner>) {
        lock(&self.stopping).get_or_insert_with(|| match owner {
            Some(owner) => owner.kill.stop_time(),
            None => AktorInstant::now(),
        });
    }

    pub(crate) fn stop(&self, owner: Option<&Arc<JobOwner>>) {
        self.mark_stopping(owner.map(Arc::as_ref));
        self.aborted.store(true, Ordering::Release);
        if let Some(owner) = owner {
            self.wake_task(owner);
        }
    }

    pub fn cut(&self, owner: &Arc<JobOwner>) {
        self.mark_stopping(Some(owner));
        if self.is_cuttable() {
            return self.stop(Some(owner));
        }

        {
            let mut result = lock(&self.result);
            if self.aborted.load(Ordering::Acquire) || !matches!(*result, JobResult::Running) {
                return;
            }
            *result = JobResult::Cutting;
        }

        let failure = er_new!(owner.source(AktorPhase::Background), JobCut);
        let delivery = owner.failed(failure.er_at(self.rules.caller));
        *lock(&self.result) = JobResult::Broke(JobBroke::Crashed, Told::Recorded(delivery));

        self.stop(Some(owner));
        // Tracked::drop skips the wake while the job is in the Cutting state.
        if self.finished.load(Ordering::Acquire) {
            self.publish(owner);
        }
    }

    // After `leave`, every answer except `StillRunning` must mean the future has dropped.
    // A job can return an error and then hang in its destructor.
    pub fn leave(&self, owner: &JobOwner) {
        {
            let mut result = lock(&self.result);
            if self.finished.load(Ordering::Acquire) {
                return;
            }

            *result = match core::mem::replace(&mut *result, JobResult::Taken) {
                JobResult::Running | JobResult::Returned => JobResult::StillRunning,
                JobResult::Failed(told) | JobResult::Broke(_, told) => {
                    JobResult::Broke(JobBroke::StillRunning, told)
                }
                other @ (JobResult::Cutting
                | JobResult::Stopped
                | JobResult::StillRunning
                | JobResult::Taken) => other,
            };
        }

        self.publish(owner);
    }

    pub async fn gone(&self) {
        self.ready.stopped().await;
    }

    #[cfg(aktor_browser_threads)]
    pub fn lose(&self, owner: &Arc<JobOwner>, delivery: &Delivery) {
        {
            let mut result = lock(&self.result);
            if matches!(*result, JobResult::Running) {
                *result = JobResult::Broke(JobBroke::Crashed, Told::Recorded(delivery.clone()));
            }
        }

        self.stop(Some(owner));
        self.publish(owner);
    }

    pub(crate) fn wake_task(&self, owner: &JobOwner) {
        wake_atomic(&self.task, |payload| {
            owner.unwinding(payload, Some(self.rules.caller));
        });
    }

    fn mark_returned(&self) -> bool {
        let mut result = lock(&self.result);
        let running = matches!(*result, JobResult::Running);
        if running {
            *result = JobResult::Returned;
        }
        running
    }

    fn run<O, Form: 'static, F, Save>(
        self: &Arc<Self>,
        work: F,
        owner: Arc<JobOwner>,
        save: Save,
    ) -> impl Future<Output = ()> + use<O, Form, F, Save>
    where
        F: Future<Output = O> + 'static,
        Save: FnOnce(Result<O::Value, (O::Err, String)>),
        O: AktorOutput<Form> + 'static,
        O::Value: 'static,
        O::Err: 'static,
    {
        let job = self.clone();
        let finish = move |value: O| {
            let result = returned(value);
            let running = job.mark_returned();

            match result {
                Ok(value) if running => {
                    owner.job_done(job.rules);
                    save(Ok(value));
                }
                Ok(_) => {}
                Err(ReturnedErr {
                    error,
                    report,
                    only_stops,
                }) => {
                    let failed = JobFailed {
                        error_type: core::any::type_name::<O::Err>(),
                    };
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        failed
                            .er_save("job error", report.clone())
                            .er_add(DidntFinish::of(job.rules.at_stop, only_stops))
                            .er_at(job.rules.caller)
                    )
                    .er_at(job.rules.caller);
                    let failure = AktorFailureInput {
                        tree: failure,
                        uncounted: crate::Uncounted::passed_on(
                            job.rules.at_stop,
                            only_stops,
                            || owner.kill.asked_to_stop(),
                        ),
                        known: None,
                    };

                    if !running {
                        owner.record(failure);
                        return;
                    }

                    // `save` can drop the error, and its destructor can panic.
                    let told = owner.job_failed(&job, failure);
                    if job.unanswered.load(Ordering::Acquire) {
                        owner.tell_app(told);
                        return save(Err((error, report)));
                    }

                    save(Err((error, report)));
                    job.fail(&owner, JobResult::Failed(told));
                }
            }
        };

        Job {
            work,
            save: Some(finish),
        }
    }
}

impl<T, E> JobAnswer<T, E> {
    #[track_caller]
    fn new(policy: AktorAtStop, owner: Option<Arc<JobOwner>>) -> Self {
        let shared = Shared::new(JobRules {
            at_stop: policy,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            caller: core::panic::Location::caller(),
        });

        Self {
            owner,
            shared: Arc::new(Shared {
                unanswered: AtomicBool::new(false),
                ..shared
            }),
            output: Arc::new(Mutex::new(JobOutput {
                value: None,
                error: None,
            })),
            waiting: None,
            taken: false,
        }
    }

    pub fn stop(&self) {
        self.shared.stop(self.owner.as_ref());
    }

    pub fn is_finished(&self) -> bool {
        self.shared.ready.is_stopping()
    }

    pub async fn finished(&self) {
        self.shared.ready.stopped().await;
    }

    pub fn poll_finished(&mut self, cx: &mut TaskContext<'_>) -> Poll<()> {
        self.shared.ready.listen(&mut self.waiting, cx)
    }

    fn take(&self) -> JobResult {
        let mut result = lock(&self.shared.result);
        self.shared.unanswered.store(true, Ordering::Release);

        match *result {
            JobResult::Running | JobResult::Returned | JobResult::Cutting => JobResult::Taken,
            JobResult::Stopped
            | JobResult::StillRunning
            | JobResult::Failed(_)
            | JobResult::Broke(..)
            | JobResult::Taken => core::mem::replace(&mut *result, JobResult::Taken),
        }
    }

    fn report(&self, why: impl core::error::Error + Send + Sync + 'static) -> String {
        let Some(owner) = &self.owner else {
            return text(er_new!(why).er_snapshot());
        };

        let source = owner.source(AktorPhase::Background);
        text(
            er_new!(source, why)
                .er_at(self.shared.rules.caller)
                .er_snapshot(),
        )
    }
}
impl<T, E: 'static> JobAnswer<T, E> {
    pub fn try_take(&mut self) -> Option<Result<T, (AktorWentError<E>, String)>> {
        if self.taken || !self.is_finished() {
            return None;
        }
        self.taken = true;

        let stopped = || (AktorWentError::Stopped, self.report(AktorStop));
        let result = self.take();
        let mut output = lock(&self.output);

        Some(match result {
            JobResult::Failed(told) => Err(match output.error.take() {
                Some((error, report)) => (AktorWentError::Failed(error), report),
                None => (AktorWentError::Crashed, told.into_report()),
            }),
            JobResult::Broke(broke, told) => Err((broke.error(), told.into_report())),
            JobResult::StillRunning => Err((
                AktorWentError::StillRunning,
                self.report(JobGone::StillRunning),
            )),
            JobResult::Stopped => Err(stopped()),
            JobResult::Taken | JobResult::Returned | JobResult::Running | JobResult::Cutting => {
                output.value.take().ok_or_else(stopped)
            }
        })
    }
}
impl<T, E> Drop for JobAnswer<T, E> {
    fn drop(&mut self) {
        self.shared.ready.forget(self.waiting);
        if self.taken {
            return;
        }

        let unread = self.take();
        if let Some(owner) = &self.owner {
            owner.tell_unread(unread);
        }
    }
}

impl<W: Future<Output = ()> + Unpin> Tracked<W> {
    fn poll(&mut self, cx: &mut TaskContext<'_>, turn: &mut Turn) -> Poll<()> {
        self.shared.task.register(cx.waker());
        if self.shared.aborted.load(Ordering::Acquire) {
            return Poll::Ready(());
        }

        let Some(work) = &mut self.work else {
            return Poll::Ready(());
        };
        self.shared.started.store(true, Ordering::Relaxed);

        let owner = &self.owner;
        let final_poll = self.shared.rules.at_stop == AktorAtStop::MustStart
            && owner
                .admission
                .upgrade()
                .is_none_or(|admission| admission.calls_closed());

        let polled = catch(|| {
            poll_turn(cx, Pin::new(work), turn, || {
                owner.kill.is_stopping()
                    || owner
                        .admission
                        .upgrade()
                        .is_none_or(|admission| admission.is_closed())
            })
        });

        #[cfg(all(aktor_dedicated, panic = "unwind"))]
        let polled = match polled {
            Err(payload) if payload.is::<crate::work::NoAnswer>() => Ok(Poll::Ready(None)),
            polled => polled,
        };

        match polled {
            Ok(Poll::Pending) if final_poll => Poll::Ready(()),
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(Some(()))) => Poll::Ready(()),
            Ok(Poll::Ready(None)) => {
                if self.shared.rules.at_stop == AktorAtStop::MustFinish
                    && self.shared.mark_returned()
                {
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        crate::report::DEPENDENCY_STOPPED
                    );
                    let delivery = owner.failed(failure.er_at(self.shared.rules.caller));
                    let told = Told::Recorded(delivery);
                    self.shared
                        .fail(owner, JobResult::Broke(JobBroke::Crashed, told));
                }
                Poll::Ready(())
            }
            Err(payload) => {
                self.shared.mark_returned();
                self.panicked(AktorPhase::Background, payload);
                Poll::Ready(())
            }
        }
    }
}
impl<W> Tracked<W> {
    fn panicked(&self, phase: AktorPhase, payload: Payload) {
        let owner = &self.owner;
        owner.job_panicked(&self.shared, phase, payload, |told| {
            self.shared
                .fail(owner, JobResult::Broke(JobBroke::Crashed, told));
        });
    }
}
impl<W> Drop for Tracked<W> {
    fn drop(&mut self) {
        self.shared.dropping.store(true, Ordering::Relaxed);
        if let Some(waker) = self.shared.task.take() {
            StoredWaker::from(waker).drop_with(|payload| {
                self.owner
                    .unwinding(payload, Some(self.shared.rules.caller));
            });
        }

        let unfinished = self.shared.mark_returned();
        if let Err(payload) = catch(|| drop(self.work.take())) {
            self.panicked(AktorPhase::Drop, payload);
        } else if unfinished {
            let started = self.shared.started.load(Ordering::Relaxed);
            self.shared.dropped(&self.owner, started);
        }

        drop(self.permit.take());
        self.shared.finished.store(true, Ordering::Release);

        let cutting = matches!(*lock(&self.shared.result), JobResult::Cutting);
        if !cutting {
            self.shared.publish(&self.owner);
        }
    }
}

impl<W: Work> Spawned<W> {
    pub fn new(admission: Arc<Admission>, external: Arc<External>, owner: Arc<JobOwner>) -> Self {
        Self {
            running: None,
            external,
            wake: None,
            context: Arc::new(Context {
                owner,
                admission,
                pending: AtomicBool::new(false),
                inbox: Mutex::new(Vec::new()),
            }),
        }
    }

    pub fn context(&self) -> Arc<Context<W>> {
        self.context.clone()
    }

    pub fn start(&mut self, work: W) {
        let job = Tracked {
            owner: self.context.owner.clone(),
            work: Some(work),
            shared: Arc::new(Shared::new(JobRules {
                at_stop: AktorAtStop::CanBeCut,
                if_it_ends: AktorIfItEnds::OwnerFails,
                caller: core::panic::Location::caller(),
            })),
            permit: None,
        };
        self.running
            .get_or_insert_default()
            .push(Running::Inside(job, Turn::default()));
    }

    pub fn is_idle(&self) -> bool {
        self.running.as_ref().is_none_or(FuturesUnordered::is_empty)
    }

    fn has_waker(&self, cx: &TaskContext<'_>) -> bool {
        self.wake
            .as_ref()
            .is_some_and(|(wake, _)| wake.waker.is(cx.waker()))
    }

    pub fn wake_jobs(&self) {
        // A job waiting for a lost reply won't wake on its own. FuturesUnordered only polls woken jobs.
        for job in self
            .running
            .iter()
            .flatten()
            .filter(|job| job.waiting_on_call())
        {
            job.shared().wake_task(&self.context.owner);
        }
    }

    pub fn stop(&mut self) {
        self.collect();
        for job in self.running.iter().flatten() {
            let shared = job.shared();
            match shared.rules.at_stop {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => {
                    shared.stop(Some(&self.context.owner));
                }
                AktorAtStop::MustStart | AktorAtStop::MustFinish => {
                    shared.wake_task(&self.context.owner);
                }
            }
        }
    }

    pub async fn drain(&mut self, finished: impl Fn(&Admission) -> bool) {
        poll_fn(|cx| {
            self.poll_serve(cx);

            if self.is_idle() && finished(&self.context.admission) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    fn drop_jobs(&mut self) {
        let running = self.running.take();
        let mut first = None;

        for work in running.into_iter().flatten() {
            if let Err(payload) = catch(|| drop(work)) {
                match (&mut first, thread::panicking()) {
                    (None, false) => {
                        first = Some(crate::panic::Failure {
                            payload,
                            later: Vec::new(),
                        })
                    }
                    (Some(failure), false) => failure.later.push(payload),
                    (_, true) => {
                        self.context.owner.unwinding(payload, None);
                    }
                }
            }
        }

        if let Some(failure) = first {
            if failure.later.is_empty() {
                crate::panic::resume(failure.payload);
            }
            crate::panic::resume(Box::new(failure));
        }
    }

    pub fn serve(&mut self) -> impl Future<Output = Infallible> + '_ {
        poll_fn(move |cx| {
            self.poll_serve(cx);
            Poll::Pending
        })
    }

    #[inline]
    pub fn poll_serve(&mut self, cx: &mut TaskContext<'_>) {
        if self.is_idle()
            && !self.external.pending.load(Ordering::Acquire)
            && !self.context.pending.load(Ordering::Acquire)
            && self.has_waker(cx)
        {
            return;
        }

        self.poll_jobs(cx);
    }

    #[inline(never)]
    fn poll_jobs(&mut self, cx: &mut TaskContext<'_>) {
        if !self.has_waker(cx) {
            let wake = Arc::new(JobWake {
                waker: StoredWaker::of(cx),
                owner: self.context.owner.clone(),
            });
            lock(&self.external.inbox).wake = Arc::downgrade(&wake);
            self.wake = Some((wake.clone(), wake.into()));
        }

        for _ in 0..32 {
            self.collect();
            let running = self.running.as_mut().filter(|jobs| !jobs.is_empty());
            let (Some(running), Some((_, wake))) = (running, &self.wake) else {
                return;
            };

            let mut jobs = TaskContext::from_waker(wake);
            #[cfg(aktor_browser_threads)]
            self.external.polling.store(true, Ordering::Relaxed);
            #[cfg(aktor_dedicated)]
            let polled = poll_set(cx.waker(), || running.poll_next_unpin(&mut jobs));
            #[cfg(not(aktor_dedicated))]
            let polled = running.poll_next_unpin(&mut jobs);
            #[cfg(aktor_browser_threads)]
            self.external.polling.store(false, Ordering::Relaxed);

            match polled {
                Poll::Ready(Some(())) => continue,
                Poll::Pending | Poll::Ready(None) => {
                    if !self.collect() {
                        return;
                    }
                }
            }
        }

        wake_current(cx, report_waker_panic);
    }

    fn collect(&mut self) -> bool {
        let mut added = false;
        if self.external.pending.load(Ordering::Acquire)
            && self.external.pending.swap(false, Ordering::AcqRel)
        {
            let mut inbox = lock(&self.external.inbox);
            added |= !inbox.jobs.is_empty();
            self.running.get_or_insert_default().extend(
                inbox
                    .jobs
                    .drain(..)
                    .map(|job| Running::Outside(job, Turn::default())),
            );
            trim(&mut inbox.jobs);
        }
        if self.context.pending.load(Ordering::Acquire)
            && self.context.pending.swap(false, Ordering::AcqRel)
        {
            let mut inbox = lock(&self.context.inbox);
            added |= !inbox.is_empty();
            self.running.get_or_insert_default().extend(
                inbox
                    .drain(..)
                    .map(|job| Running::Inside(job, Turn::default())),
            );
            trim(&mut inbox);
        }
        added
    }
}
impl<W: Work> Drop for Spawned<W> {
    fn drop(&mut self) {
        let _visible = ActorContextGuard::enter(Some(self.context.clone()));
        let _polling = Polling(POLLING.replace(true));

        self.context.admission.refuse_jobs();
        self.context.admission.shutdown();
        self.collect();
        self.drop_jobs();
    }
}

pub fn scoped<W: Work, F: Future>(context: Arc<Context<W>>, future: F) -> Scoped<W, F> {
    Scoped {
        context: Some(context),
        context_installed: false,
        future: Some(future),
    }
}

struct Polling(bool);
impl Drop for Polling {
    fn drop(&mut self) {
        POLLING.set(self.0);
    }
}

pub struct ActorContextGuard {
    previous: Option<Active>,
}
impl ActorContextGuard {
    fn enter<W: Work>(context: Option<Arc<Context<W>>>) -> Self {
        Self {
            previous: set_active(context.map(W::active)),
        }
    }

    fn leave<W: Work>(mut self) -> Option<Arc<Context<W>>> {
        let active = set_active(self.previous.take());

        core::mem::forget(self);
        active.and_then(W::context)
    }
}
impl Drop for ActorContextGuard {
    fn drop(&mut self) {
        drop(set_active(self.previous.take()));
    }
}

impl<W: Work, F: Future> Future for Scoped<W, F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<F::Output> {
        let this = self.project();
        let Some(future) = this.future.as_pin_mut() else {
            consumed()
        };

        if W::DEDICATED_THREAD {
            if let Some(context) = this.context.take() {
                let previous = set_active(Some(W::active(context)));

                *this.context_installed = true;
                drop(previous);
            }

            let _polling = Polling(POLLING.replace(true));

            return future.poll(cx);
        }

        let guard = ActorContextGuard::enter(this.context.take());
        let polled = future.poll(cx);

        *this.context = guard.leave();
        polled
    }
}

#[cfg(all(test, aktor_tokio))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn save_error_before_publishing_failure() {
        let owner = Arc::new(JobOwner {
            starting: AtomicBool::new(false),
            #[cfg(aktor_browser_threads)]
            in_turn: AtomicBool::new(false),
            admission: std::sync::Weak::new(),
            name: "jobs".into(),
            kind: crate::AktorExecution::TokioTask,
            kill: crate::AktorGroup::with_grace(core::time::Duration::from_secs(1)).killswitch(),
            #[cfg(aktor_threads)]
            in_runner: false,
        });
        let shared = Arc::new(Shared::new(JobRules {
            at_stop: AktorAtStop::MustFinish,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            caller: core::panic::Location::caller(),
        }));
        let job = shared.clone();
        let mut saved = false;

        shared
            .run(
                async { Err::<(), ((), String)>(((), "disk full".into())) },
                owner,
                |_| saved = matches!(*lock(&job.result), JobResult::Returned),
            )
            .await;

        assert!(saved);
    }
}
