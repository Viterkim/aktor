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
use crate::report::{JobCut, JobStopped};
use crate::turn::{Turn, poll_turn};
use crate::types::output::JobFailed;
use crate::waker::{Payload, Theirs, Waiter, again, at_hand, wake_atomic};
use crate::{AktorAtStop, AktorJobError, AktorJobOutput, AktorPhase, Delivery};
use alloc::{boxed::Box, task::Wake, vec::Vec};
use core::{
    convert::Infallible,
    future::{Future, poll_fn},
    mem::ManuallyDrop,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context as TaskContext, Poll, Waker, ready},
};
use er::*;
use futures_util::{StreamExt, stream::FuturesUnordered, task::AtomicWaker};
use std::{any::Any, cell::Cell, sync::Arc, thread};

#[cfg(aktor_threads)]
pub type LocalWork = Pin<Box<dyn Future<Output = ()>>>;
#[cfg(all(aktor_task, not(target_family = "wasm")))]
pub type SendWork = Pin<Box<dyn Future<Output = ()> + Send>>;
// Nothing in the browser is `Send`, and as a plain box it would be the same type as `LocalWork`.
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
    // With a destructor in here every access would check that it's registered first.
    static ACTIVE: Cell<Option<ManuallyDrop<Active>>> = const { Cell::new(None) };
    // We need POLLING because ACTIVE stays set on the whole actor thread, even during unrelated Tokio tasks.
    static POLLING: Cell<bool> = const { Cell::new(false) };
}

fn set_active(active: Option<Active>) -> Option<Active> {
    ACTIVE
        .replace(active.map(ManuallyDrop::new))
        .map(ManuallyDrop::into_inner)
}

fn with_active<T>(look: impl FnOnce(Option<&Active>) -> T) -> T {
    let active = ACTIVE.take();
    let seen = look(active.as_deref());

    ACTIVE.set(active);
    seen
}

#[derive(Clone)]
pub(crate) enum Active {
    #[cfg(aktor_threads)]
    Local(Arc<Context<LocalWork>>),
    #[cfg(aktor_task)]
    Send(Arc<Context<SendWork>>),
}

pub(crate) trait Work: Future<Output = ()> + Unpin + Sized + 'static {
    const STAYS: bool;

    #[cfg(not(target_family = "wasm"))]
    fn boxed(work: impl Future<Output = ()> + Send + 'static) -> Self;
    #[cfg(target_family = "wasm")]
    fn boxed(work: impl Future<Output = ()> + 'static) -> Self;

    fn active(context: Arc<Context<Self>>) -> Active;
    fn context(active: Active) -> Option<Arc<Context<Self>>>;
}
#[cfg(aktor_threads)]
impl Work for LocalWork {
    const STAYS: bool = true;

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
    const STAYS: bool = false;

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
    /// When the thread traps in a `turn`, only this still says where it was.
    #[cfg(aktor_browser_threads)]
    pub in_turn: AtomicBool,
    pub admission: std::sync::Weak<Admission>,
    pub name: String,
    pub kind: crate::AktorExecution,
    pub kill: crate::AktorKillSwitch,
    #[cfg(aktor_threads)]
    pub in_runner: bool,
    pub turns: Arc<crate::group::turns::Turns>,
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

    fn refused(&self, caller: &'static core::panic::Location<'static>) {
        let failure = er_new!(self.source(AktorPhase::Background), JobStopped::Refused);
        self.failed(failure.er_at(caller));
    }

    #[cold]
    pub fn caught(&self, payload: Payload) {
        self.unwinding(payload, None);
    }

    pub fn unwinding(
        &self,
        payload: Box<dyn Any + Send>,
        spawned_at: Option<ErSrcLocation>,
    ) -> Option<Delivery> {
        self.panicked(AktorPhase::Drop, payload, spawned_at)
    }

    fn panicked(
        &self,
        phase: AktorPhase,
        payload: Box<dyn Any + Send>,
        spawned_at: Option<ErSrcLocation>,
    ) -> Option<Delivery> {
        let mut first = None;

        each(payload, |payload, _| {
            let mut record = |p: &Box<dyn Any + Send>| {
                let phase = match first {
                    None => phase.clone(),
                    Some(_) => AktorPhase::Drop,
                };
                let failure = er_new!(self.source(phase), panics_in(p));
                let delivery = self.failed(match spawned_at {
                    Some(caller) => failure.er_at(caller),
                    None => failure,
                });
                first.get_or_insert(delivery);
            };
            record(&payload);
            dispose_with(payload, record);
        });

        first
    }
}

/// Dropping the receipt leaves the job running on its actor.
pub struct AktorJobReceipt<T, E = Infallible> {
    shared: Arc<Shared>,
    output: Arc<Mutex<JobOutput<T, E>>>,
    owner: Option<Arc<JobOwner>>,
    aborted: AtomicBool,
    taken: bool,
}

struct JobOutput<T, E> {
    value: Option<T>,
    error: Option<E>,
}

pub(crate) struct Shared {
    pub(crate) policy: AktorAtStop,
    caller: &'static core::panic::Location<'static>,
    result: Mutex<JobResult>,
    aborted: AtomicBool,
    abandoned: AtomicBool,
    finished: AtomicBool,
    task: AtomicWaker,
    joiner: Waiter,
}

enum JobResult {
    Refused,
    Running,
    Returned,
    Cutting,
    Cut(Delivery),
    Failed { delivery: Delivery, quit: bool },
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

        // Keep the future pinned until Tracked drops it. Its destructor can panic.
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
    /// Stays on when the thread traps in a job.
    #[cfg(aktor_browser_threads)]
    polling: AtomicBool,
}

#[derive(Default)]
struct ExternalInbox {
    jobs: Vec<Tracked<ExternalWork>>,
    wake: std::sync::Weak<JobWake>,
}

// FuturesUnordered keeps the waker it's polled with, and somebody else's waker can panic, so it gets this one.
struct JobWake {
    theirs: Theirs,
    owner: Arc<JobOwner>,
}
impl Wake for JobWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.theirs
            .wake_by_ref(|payload| self.owner.caught(payload));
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

    fn waits(&self) -> bool {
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
        stays: bool,
        #[pin]
        future: Option<F>,
    }
    impl<W: Work, F> PinnedDrop for Scoped<W, F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            let context = if *this.stays {
                set_active(None).and_then(W::context)
            } else {
                this.context.take()
            };
            let Some(context) = context else {
                return;
            };

            // A call that got cut can still panic while it drops, so its actor has to stay the running one until then.
            let _visible = Visible::enter(Some(context.clone()));
            let _polling = Polling(POLLING.replace(true));

            // This drop can also start a job that nobody would run anymore.
            context.admission.refuse_jobs();
            context.admission.shutdown();
            this.future.set(None);
        }
    }
}

/// Run work beside this actor's calls. Use `MustFinish` when cleanup needs the job to finish.
#[track_caller]
pub fn aktor_spawn<O, Form>(work: impl Future<Output = O> + Send + 'static, policy: AktorAtStop)
where
    Form: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Err: 'static,
    O::Value: 'static,
{
    let caller = core::panic::Location::caller();

    #[cfg(feature = "local")]
    if let Some(jobs) = crate::stopping::local_jobs() {
        return jobs.spawn(work, policy, caller);
    }

    match with_active(|active| active.cloned()) {
        #[cfg(aktor_threads)]
        Some(Active::Local(context)) if POLLING.get() => {
            return context.spawn(work, policy, caller);
        }
        #[cfg(aktor_threads)]
        Some(Active::Local(_)) => {}
        #[cfg(aktor_task)]
        Some(Active::Send(context)) => {
            return context.spawn(work, policy, caller);
        }
        None => {}
    }

    panic!("aktor_spawn needs a running actor")
}

/// Run work that can hold thread local state on a dedicated actor thread.
#[cfg(aktor_threads)]
#[track_caller]
pub fn aktor_spawn_local<O, Form>(work: impl Future<Output = O> + 'static, policy: AktorAtStop)
where
    Form: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Err: 'static,
    O::Value: 'static,
{
    if let Some(Active::Local(context)) = with_active(|active| active.cloned())
        && POLLING.get()
    {
        return context.spawn(work, policy, core::panic::Location::caller());
    }

    panic!("aktor_spawn_local needs a running actor on a dedicated thread")
}

/// While we're unwinding, a panic from a drop can't go any further, so the running actor or work reports it.
pub fn unwinding(
    payload: Box<dyn Any + Send>,
    caller: Option<&'static core::panic::Location<'static>>,
) {
    #[cfg(aktor_works)]
    if let Some(work) = crate::work::Work::current() {
        let failure = er_new!(
            work.source(crate::AktorAt::Drop),
            crate::panic::panic_report(payload)
        );
        return work.tell(failure.er_at(caller.unwrap_or(work.caller)));
    }

    match native_stopping() {
        Some(active) => {
            active.owner.unwinding(payload, caller);
        }
        None => crate::panic::dispose_secondary(payload),
    }
}

pub fn aside() -> Visible {
    Visible {
        previous: set_active(None),
    }
}

pub fn is_here() -> bool {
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
                policy: AktorAtStop,
                caller: &'static core::panic::Location<'static>,
            )
            where
                O: AktorJobOutput<Form> + 'static,
                O::Err: 'static,
                O::Value: 'static,
            {
                let shared = Arc::new(Shared::new(policy, caller));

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
                    JobAdmission::Queued => {}
                    JobAdmission::Closing(rejected) => {
                        match policy {
                            AktorAtStop::CanBeCut | AktorAtStop::CantStop => {}
                            AktorAtStop::MustFinish => self.owner.refused(caller),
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
    fn new(policy: AktorAtStop, caller: &'static core::panic::Location<'static>) -> Self {
        Self {
            policy,
            caller,
            result: Mutex::new(JobResult::Running),
            aborted: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            task: AtomicWaker::new(),
            joiner: Waiter::default(),
        }
    }

    fn fail(&self, delivery: Delivery) {
        *lock(&self.result) = JobResult::Failed {
            delivery,
            quit: Turn::got_quit(),
        };
    }

    pub(crate) fn stop(&self, owner: Option<&Arc<JobOwner>>) {
        self.aborted.store(true, Ordering::Release);
        if let Some(owner) = owner {
            self.wake_task(owner);
        }
    }

    pub(crate) fn cut(&self, owner: &JobOwner) {
        {
            let mut result = lock(&self.result);
            if self.aborted.load(Ordering::Acquire) || !matches!(*result, JobResult::Running) {
                return;
            }
            *result = JobResult::Cutting;
        }

        let cut = JobCut {
            grace: Some(owner.kill.grace()),
        };
        let failure = er_new!(owner.source(AktorPhase::Background), cut);
        let delivery = owner.failed(failure.er_at(self.caller));
        *lock(&self.result) = JobResult::Cut(delivery);

        self.aborted.store(true, Ordering::Release);
        self.wake_stopped(owner);
    }

    pub fn abandon(&self, owner: &JobOwner) {
        self.aborted.store(true, Ordering::Release);
        self.abandoned.store(true, Ordering::Release);
        self.wake_stopped(owner);
    }

    #[cfg(aktor_browser_threads)]
    pub fn lose(&self, owner: &JobOwner, delivery: &Delivery) {
        {
            let mut result = lock(&self.result);
            if matches!(*result, JobResult::Running) {
                *result = JobResult::Failed {
                    delivery: delivery.clone(),
                    quit: false,
                };
            }
        }

        self.abandon(owner);
    }

    fn wake_stopped(&self, owner: &JobOwner) {
        self.wake_task(owner);
        self.wake_joiner(owner);
    }

    fn wake_task(&self, owner: &JobOwner) {
        wake_atomic(&self.task, |payload| {
            owner.unwinding(payload, Some(self.caller));
        });
    }

    fn wake_joiner(&self, owner: &JobOwner) {
        self.joiner.take().wake(|payload| {
            owner.unwinding(payload, Some(self.caller));
        });
    }

    fn mark_returned(&self) -> bool {
        let mut state = lock(&self.result);
        match *state {
            JobResult::Running => {
                *state = JobResult::Returned;
                true
            }
            JobResult::Refused
            | JobResult::Returned
            | JobResult::Cutting
            | JobResult::Cut(_)
            | JobResult::Failed { .. } => false,
        }
    }

    fn run<O, Form: 'static, F, Save>(
        self: &Arc<Self>,
        work: F,
        owner: Arc<JobOwner>,
        save: Save,
    ) -> impl Future<Output = ()> + use<O, Form, F, Save>
    where
        F: Future<Output = O> + 'static,
        Save: FnOnce(Result<O::Value, O::Err>),
        O: AktorJobOutput<Form> + 'static,
        O::Value: 'static,
        O::Err: 'static,
    {
        let job = self.clone();
        let finish = move |value: O| {
            let result = value.into_job();
            let running = job.mark_returned();

            match result {
                Ok(value) if running => save(Ok(value)),
                Ok(_) => {}
                Err((error, report)) => {
                    let failed = JobFailed {
                        error_type: core::any::type_name::<O::Err>(),
                    };
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        failed
                            .er_save("what your job returned", report)
                            .er_at(job.caller)
                    )
                    .er_at(job.caller);
                    let failure = AktorFailureInput {
                        tree: failure,
                        uncounted: Turn::got_quit().then_some(crate::Uncounted::WhileClosing),
                        known: None,
                    };

                    let delivery = owner.record(failure);
                    if running {
                        save(Err(error));
                        job.fail(delivery);
                    }
                }
            }
        };

        Job {
            work,
            save: Some(finish),
        }
    }
}

impl<T, E> AktorJobReceipt<T, E> {
    #[track_caller]
    fn new(policy: AktorAtStop, owner: Option<Arc<JobOwner>>) -> Self {
        Self {
            owner,
            aborted: AtomicBool::new(false),
            shared: Arc::new(Shared::new(policy, core::panic::Location::caller())),
            output: Arc::new(Mutex::new(JobOutput {
                value: None,
                error: None,
            })),
            taken: false,
        }
    }

    pub fn abort(&self) {
        if !self.shared.aborted.load(Ordering::Acquire) {
            self.aborted.store(true, Ordering::Release);
        }
        self.shared.stop(self.owner.as_ref());
    }

    fn mark_quit(&self) {
        if self
            .owner
            .as_ref()
            .is_some_and(|owner| owner.kill.closed_by_quit())
        {
            Turn::mark_quit();
        }
    }

    fn stopped(&self, reason: JobStopped) -> (AktorJobError<E>, String)
    where
        E: 'static,
    {
        self.mark_quit();
        reason.report(self.shared.policy, self.shared.caller)
    }

    fn cancelled(&self) -> (AktorJobError<E>, String)
    where
        E: 'static,
    {
        self.stopped(if self.aborted.load(Ordering::Acquire) {
            JobStopped::Aborted
        } else {
            JobStopped::ActorClosed
        })
    }

    fn is_finished(&self) -> bool {
        self.shared.finished.load(Ordering::Acquire)
    }
}
impl<T, E: 'static> AktorJobReceipt<T, E> {
    fn poll_result(&self, cx: &mut TaskContext<'_>) -> Poll<Result<T, (AktorJobError<E>, String)>> {
        self.shared.joiner.register(cx);
        let result = lock(&self.shared.result);
        let abandoned = self.shared.abandoned.load(Ordering::Acquire);

        match &*result {
            JobResult::Cut(delivery) => {
                let delivery = delivery.clone();
                drop(result);
                self.mark_quit();
                return Poll::Ready(Err((AktorJobError::Crashed, delivery.report())));
            }
            JobResult::Failed { delivery, quit } if self.is_finished() || abandoned => {
                let (delivery, quit) = (delivery.clone(), *quit);
                drop(result);

                if quit {
                    Turn::mark_quit();
                }

                let error = match lock(&self.output).error.take() {
                    Some(data) => AktorJobError::Failed(data),
                    None => AktorJobError::Crashed,
                };
                return Poll::Ready(Err((error, delivery.report())));
            }
            JobResult::Refused => {
                drop(result);
                return Poll::Ready(Err(self.stopped(JobStopped::Refused)));
            }
            JobResult::Returned if self.is_finished() => {}
            JobResult::Running | JobResult::Returned | JobResult::Cutting if abandoned => {
                drop(result);
                return Poll::Ready(Err(self.cancelled()));
            }
            JobResult::Running
            | JobResult::Returned
            | JobResult::Cutting
            | JobResult::Failed { .. } => {
                return Poll::Pending;
            }
        }
        drop(result);

        let value = lock(&self.output).value.take();
        Poll::Ready(value.ok_or_else(|| self.cancelled()))
    }
}
impl<T, E: 'static> Future for AktorJobReceipt<T, E> {
    type Output = Result<T, (AktorJobError<E>, String)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        if self.taken {
            consumed();
        }

        let result = ready!(self.poll_result(cx));
        self.taken = true;
        drop(self.shared.joiner.take());
        Poll::Ready(result)
    }
}
impl<T, E> Drop for AktorJobReceipt<T, E> {
    fn drop(&mut self) {
        if !self.taken {
            drop(self.shared.joiner.take());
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
        let owner = &self.owner;
        let polled = catch(|| {
            poll_turn(cx, Pin::new(work), turn, || {
                owner.kill.is_stopping()
                    || owner
                        .admission
                        .upgrade()
                        .is_none_or(|admission| admission.is_closed())
            })
        });

        match polled {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(Some(()))) => Poll::Ready(()),
            Ok(Poll::Ready(None)) => {
                if self.shared.policy == AktorAtStop::MustFinish && self.shared.mark_returned() {
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        crate::report::DEPENDENCY_STOPPED
                    );
                    self.shared
                        .fail(owner.failed(failure.er_at(self.shared.caller)));
                }
                Poll::Ready(())
            }
            Err(payload) => {
                let caller = Some(self.shared.caller);
                let failure = owner.panicked(AktorPhase::Background, payload, caller);

                let mut state = lock(&self.shared.result);
                if let Some(delivery) = failure
                    && matches!(*state, JobResult::Running)
                {
                    *state = JobResult::Failed {
                        delivery,
                        quit: false,
                    };
                }
                Poll::Ready(())
            }
        }
    }
}
impl<W> Drop for Tracked<W> {
    fn drop(&mut self) {
        if let Some(waker) = self.shared.task.take() {
            Theirs::from(waker).drop_with(|payload| {
                self.owner.unwinding(payload, Some(self.shared.caller));
            });
        }

        let panicked = catch(|| drop(self.work.take()))
            .err()
            .and_then(|payload| self.owner.unwinding(payload, Some(self.shared.caller)));

        drop(self.permit.take());
        {
            let mut result = lock(&self.shared.result);
            if matches!(*result, JobResult::Running) {
                *result = match panicked {
                    Some(delivery) => JobResult::Failed {
                        delivery,
                        quit: false,
                    },
                    None => JobResult::Returned,
                };
            }
            self.shared.finished.store(true, Ordering::Release);
        }

        self.shared.wake_joiner(&self.owner);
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
            shared: Arc::new(Shared::new(
                AktorAtStop::CanBeCut,
                core::panic::Location::caller(),
            )),
            permit: None,
        };
        self.running
            .get_or_insert_default()
            .push(Running::Inside(job, Turn::default()));
    }

    pub fn is_idle(&self) -> bool {
        self.running.as_ref().is_none_or(FuturesUnordered::is_empty)
    }

    fn wakes(&self, cx: &TaskContext<'_>) -> bool {
        self.wake
            .as_ref()
            .is_some_and(|(wake, _)| wake.theirs.is(cx.waker()))
    }

    pub fn wake_jobs(&self) {
        // A dead call can't wake its job, and FuturesUnordered only polls jobs that wake.
        for job in self.running.iter().flatten().filter(|job| job.waits()) {
            job.shared().wake_task(&self.context.owner);
        }
    }

    pub fn stop(&mut self) {
        self.collect();
        for job in self.running.iter().flatten() {
            let shared = job.shared();
            match shared.policy {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => {
                    shared.stop(Some(&self.context.owner));
                }
                AktorAtStop::MustFinish => shared.wake_task(&self.context.owner),
            }
        }
    }

    pub async fn drain(&mut self, over: impl Fn(&Admission) -> bool) {
        poll_fn(|cx| {
            self.poll_serve(cx);

            if self.is_idle() && over(&self.context.admission) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// What a job starts while it drops is for whoever polls next.
    pub fn cut(&mut self) {
        self.collect();
        for job in self.running.iter().flatten() {
            let shared = job.shared();
            match shared.policy {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => {}
                AktorAtStop::MustFinish => shared.cut(&self.context.owner),
            }
        }

        self.let_go();
    }

    /// Catches drops per job so one panic doesn't skip the rest or double panic.
    fn let_go(&mut self) {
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
                    (Some(failure), false) => failure.push(payload),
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
            && self.wakes(cx)
        {
            return;
        }

        self.poll_jobs(cx);
    }

    #[inline(never)]
    fn poll_jobs(&mut self, cx: &mut TaskContext<'_>) {
        if !self.wakes(cx) {
            let wake = Arc::new(JobWake {
                theirs: Theirs::of(cx),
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

        again(cx, at_hand);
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
        }
        added
    }
}
impl<W: Work> Drop for Spawned<W> {
    fn drop(&mut self) {
        let _visible = Visible::enter(Some(self.context.clone()));
        let _polling = Polling(POLLING.replace(true));

        self.context.admission.refuse_jobs();
        self.context.admission.shutdown();
        self.collect();
        self.let_go();
    }
}

pub fn scoped<W: Work, F: Future>(context: Arc<Context<W>>, future: F) -> Scoped<W, F> {
    Scoped {
        context: Some(context),
        stays: false,
        future: Some(future),
    }
}

struct Polling(bool);
impl Drop for Polling {
    fn drop(&mut self) {
        POLLING.set(self.0);
    }
}

pub struct Visible {
    previous: Option<Active>,
}
impl Visible {
    fn enter<W: Work>(context: Option<Arc<Context<W>>>) -> Self {
        Self {
            previous: set_active(context.map(W::active)),
        }
    }

    fn leave<W: Work>(mut self) -> Option<Arc<Context<W>>> {
        let ours = set_active(self.previous.take());

        core::mem::forget(self);
        ours.and_then(W::context)
    }
}
impl Drop for Visible {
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

        if W::STAYS {
            if let Some(context) = this.context.take() {
                let previous = set_active(Some(W::active(context)));

                *this.stays = true;
                drop(previous);
            }

            let _polling = Polling(POLLING.replace(true));

            return future.poll(cx);
        }

        let visible = Visible::enter(this.context.take());
        let polled = future.poll(cx);

        *this.context = visible.leave();
        polled
    }
}

shows! {
    [T, E] AktorJobReceipt<T, E> (receipt =>
        actor: receipt.owner.as_ref().map_or("", |owner| owner.name.as_str()),
        job: format_args!("{}", receipt.shared.caller)
    );
}

#[cfg(all(test, aktor_tokio))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn error_before_failed() {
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
            turns: Default::default(),
        });
        let shared = Arc::new(Shared::new(
            AktorAtStop::MustFinish,
            core::panic::Location::caller(),
        ));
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
