mod impls;
mod stopping;
pub use stopping::{NativeStopGuard, NativeStopping};

use crate::AktorFailureInput;
use crate::lock::{Mutex, lock};
use crate::queue::{Admission, JobAdmission, JobFrom, JobPermit};
use crate::report::refused;
use crate::turn::{Turn, poll_turn};
use crate::types::output::JobFailed;
use crate::waker;
use crate::{AktorJob, AktorJobError, AktorJobOutput, AktorPhase, Delivery};
use alloc::{boxed::Box, vec::Vec};
use core::{
    convert::Infallible,
    future::{Future, poll_fn},
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context as TaskContext, Poll, Waker},
};
use er::*;
use futures_util::{StreamExt, stream::FuturesUnordered, task::AtomicWaker};
use std::{
    any::Any,
    cell::{Cell, RefCell},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    thread,
};

#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub type LocalWork = Pin<Box<dyn Future<Output = ()>>>;
#[cfg(all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")))]
pub type SendWork = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(all(feature = "bevy", target_family = "wasm"))]
pub type SendWork = Pin<Box<dyn Future<Output = ()>>>;

std::thread_local! {
    static ACTIVE: RefCell<Option<Active>> = const { RefCell::new(None) };
    // We need POLLING because ACTIVE stays set on the whole actor thread, even during unrelated Tokio tasks.
    static POLLING: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone)]
pub(crate) enum Active {
    #[cfg(all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ))]
    Local(Arc<Context<LocalWork>>),
    #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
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
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
impl Work for LocalWork {
    const STAYS: bool = true;

    fn boxed(work: impl Future<Output = ()> + Send + 'static) -> Self {
        Box::pin(work)
    }

    fn active(context: Arc<Context<Self>>) -> Active {
        Active::Local(context)
    }

    fn context(active: Active) -> Option<Arc<Context<Self>>> {
        match active {
            Active::Local(context) => Some(context),
            #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
            Active::Send(_) => None,
        }
    }
}
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl Work for SendWork {
    const STAYS: bool = false;

    #[cfg(not(target_family = "wasm"))]
    fn boxed(work: impl Future<Output = ()> + Send + 'static) -> Self {
        Box::pin(work)
    }

    #[cfg(target_family = "wasm")]
    fn boxed(work: impl Future<Output = ()> + 'static) -> Self {
        Box::pin(work)
    }

    fn active(context: Arc<Context<Self>>) -> Active {
        Active::Send(context)
    }

    fn context(active: Active) -> Option<Arc<Context<Self>>> {
        match active {
            Active::Send(context) => Some(context),
            #[cfg(all(
                any(feature = "tokio", feature = "std_thread"),
                not(target_family = "wasm")
            ))]
            Active::Local(_) => None,
        }
    }
}

pub(crate) struct Context<W> {
    owner: Arc<JobOwner>,
    admission: Arc<Admission>,
    pending: AtomicBool,
    inbox: Mutex<Vec<Tracked<W>>>,
    #[cfg(aktor_dedicated)]
    retire: Arc<dyn Fn() + Send + Sync>,
}

pub(crate) struct JobOwner {
    pub starting: AtomicBool,
    pub admission: std::sync::Weak<Admission>,
    pub name: String,
    pub kind: crate::AktorExecution,
    pub kill: crate::AktorKillSwitch,
}
impl JobOwner {
    pub fn source(&self, phase: AktorPhase) -> crate::AktorFailureSource<()> {
        crate::AktorFailureSource::actor((), self.name.clone(), self.kind, phase)
    }

    fn failed(&self, failure: ErTree<crate::AktorFailureSource<()>>) -> Delivery {
        self.kill.record_failure(
            AktorFailureInput::from_tree(failure),
            self.starting.load(Ordering::Acquire),
            |_| {},
        )
    }

    fn refused(&self, caller: &'static core::panic::Location<'static>) {
        self.failed(er_new!(
            self.source(AktorPhase::Background),
            crate::report::JobRefused::new(caller)
        ));
    }

    fn failed_keeping<R>(
        &self,
        failure: ErTree<crate::AktorFailureSource<()>>,
        in_report: impl FnOnce() -> R,
    ) -> (Delivery, Option<R>) {
        self.kill.record_keeping(
            AktorFailureInput::from_tree(failure),
            self.starting.load(Ordering::Acquire),
            None,
            |_| {},
            in_report,
        )
    }

    pub fn unwinding(&self, payload: Box<dyn Any + Send>) {
        crate::panic::each(payload, |payload, _| {
            let record = |p: &Box<dyn Any + Send>| {
                self.failed(er_new!(
                    self.source(AktorPhase::Drop),
                    crate::panic::panic_tree(p)
                ));
            };
            record(&payload);
            crate::panic::dispose_with(payload, record);
        });
    }
}

/// Dropping the receipt leaves the job running on its actor.
pub struct AktorOwnerTask<T, E = Infallible> {
    shared: Arc<Shared>,
    output: Arc<Mutex<JobOutput<T, E>>>,
}

struct JobOutput<T, E> {
    value: Option<T>,
    error: Option<E>,
}

pub(crate) struct Shared {
    pub(crate) policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
    result: Mutex<JobResult>,
    aborted: AtomicBool,
    abandoned: AtomicBool,
    finished: AtomicBool,
    task: AtomicWaker,
    joiner: AtomicWaker,
}

enum JobResult {
    Running,
    Returned,
    Cutting,
    Cut(Delivery),
    Failed(Delivery),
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
            crate::message::consumed();
        };
        save(value);
        Poll::Ready(())
    }
}

type ExternalWork = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) struct External {
    inbox: Mutex<ExternalInbox>,
    pending: AtomicBool,
}

#[derive(Default)]
struct ExternalInbox {
    jobs: Vec<Tracked<ExternalWork>>,
    wake: std::sync::Weak<Waker>,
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
}
impl<W: Work> Future for Running<W> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        match self.get_mut() {
            Self::Inside(job, turn) => job.poll(cx, turn),
            Self::Outside(job, turn) => job.poll(cx, turn),
        }
    }
}

pub struct Spawned<W: Work> {
    running: FuturesUnordered<Running<W>>,
    external: Arc<External>,
    wake: Option<Arc<Waker>>,
    context: Arc<Context<W>>,
}

pin_project_lite::pin_project! {
    pub(crate) struct Scoped<W, F> {
        context: Option<Arc<Context<W>>>,
        stays: bool,
        #[pin]
        future: F,
    }
    impl<W, F> PinnedDrop for Scoped<W, F> {
        fn drop(this: Pin<&mut Self>) {
            if this.stays {
                let ours = ACTIVE.with(|active| active.replace(None));

                drop(ours);
            }
        }
    }
}

/// Run work beside this actor's calls. Use `FinishBeforeEnd` when cleanup needs the job to finish.
#[track_caller]
pub fn aktor_spawn<O, Form>(work: impl Future<Output = O> + Send + 'static, policy: AktorJob)
where
    Form: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Error: 'static,
    O::Value: 'static,
{
    let caller = core::panic::Location::caller();

    #[cfg(feature = "local")]
    if let Some(jobs) = crate::stopping::local_jobs() {
        return jobs.spawn(work, policy, caller);
    }

    spawn(
        work,
        policy,
        caller,
        core::convert::identity,
        Handover::Receipt,
    );
}

#[derive(Clone, Copy)]
pub enum Handover {
    Receipt,
    #[cfg(aktor_dedicated)]
    WithReport,
}

#[track_caller]
pub fn spawn<O, Form: 'static, L>(
    work: impl Future<Output = O> + Send + 'static,
    policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
    save: impl FnOnce(Result<O::Value, O::Error>) -> L + Send + 'static,
    handover: Handover,
) where
    O: AktorJobOutput<Form> + 'static,
    O::Error: 'static,
    O::Value: 'static,
    L: 'static,
{
    let active = ACTIVE.with(|active| active.borrow().clone());
    match active {
        #[cfg(all(
            any(feature = "tokio", feature = "std_thread"),
            not(target_family = "wasm")
        ))]
        Some(Active::Local(context)) if POLLING.get() => {
            return context.spawn(work, policy, caller, save, handover);
        }
        #[cfg(all(
            any(feature = "tokio", feature = "std_thread"),
            not(target_family = "wasm")
        ))]
        Some(Active::Local(_)) => {}
        #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
        Some(Active::Send(context)) => {
            return context.spawn(work, policy, caller, save, handover);
        }
        None => {}
    }

    panic!("aktor_spawn needs a running actor")
}

/// Run work that can hold thread local state on a dedicated actor thread.
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
#[track_caller]
pub fn aktor_spawn_local<O, Form>(work: impl Future<Output = O> + 'static, policy: AktorJob)
where
    Form: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Error: 'static,
    O::Value: 'static,
{
    spawn_local(
        work,
        policy,
        core::panic::Location::caller(),
        core::convert::identity,
        Handover::Receipt,
    );
}

#[cfg(aktor_dedicated)]
#[track_caller]
pub fn spawn_local<O, Form: 'static, L>(
    work: impl Future<Output = O> + 'static,
    policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
    save: impl FnOnce(Result<O::Value, O::Error>) -> L + 'static,
    handover: Handover,
) where
    O: AktorJobOutput<Form> + 'static,
    O::Error: 'static,
    O::Value: 'static,
    L: 'static,
{
    if let Some(Active::Local(context)) = ACTIVE.with(|active| active.borrow().clone())
        && POLLING.get()
    {
        return context.spawn(work, policy, caller, save, handover);
    }

    panic!("aktor_spawn_local needs a running actor on a dedicated thread")
}

pub fn native_stopping() -> Option<NativeStopping> {
    ACTIVE.with(|active| active.borrow().as_ref().and_then(Active::stopping))
}

#[cfg(aktor_dedicated)]
#[track_caller]
pub fn aktor_retire() {
    let retire = ACTIVE.with(|active| active.borrow().as_ref().and_then(Active::retire));

    match retire {
        Some(retire) => retire(),
        None => panic!(
            "aktor_retire only works inside a running actor's start, call, end or spawned work"
        ),
    }
}

impl Active {
    fn stopping(&self) -> Option<NativeStopping> {
        match self {
            #[cfg(all(
                any(feature = "tokio", feature = "std_thread"),
                not(target_family = "wasm")
            ))]
            Self::Local(context) => POLLING.get().then(|| context.stopping()),
            #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
            Self::Send(context) => Some(context.stopping()),
            #[cfg(not(any(
                all(
                    any(feature = "tokio", feature = "std_thread"),
                    not(target_family = "wasm")
                ),
                feature = "bevy"
            )))]
            _ => match *self {},
        }
    }

    #[cfg(aktor_dedicated)]
    fn retire(&self) -> Option<Arc<dyn Fn() + Send + Sync>> {
        match self {
            #[cfg(all(
                any(feature = "tokio", feature = "std_thread"),
                not(target_family = "wasm")
            ))]
            Self::Local(context) => POLLING.get().then(|| context.retire.clone()),
            #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
            Self::Send(context) => Some(context.retire.clone()),
            #[cfg(not(any(
                all(
                    any(feature = "tokio", feature = "std_thread"),
                    not(target_family = "wasm")
                ),
                feature = "bevy"
            )))]
            _ => match *self {},
        }
    }
}

#[cfg(aktor_dedicated)]
pub fn inside_group(group: &crate::AktorKillSwitch) -> bool {
    ACTIVE.with_borrow(|active| match active {
        Some(Active::Local(context)) => POLLING.get() && context.owner.kill.same_group(group),
        #[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
        Some(Active::Send(context)) => context.owner.kill.same_group(group),
        None => false,
    })
}

impl<W> Context<W> {
    fn stopping(&self) -> NativeStopping {
        NativeStopping::new(self.admission.clone(), self.owner.clone())
    }
}

#[cfg(any(not(target_family = "wasm"), feature = "bevy"))]
macro_rules! inside_spawn {
    ($work:ty $(, $send:ident)?) => {
        impl Context<$work> {
            fn spawn<O, Form: 'static, L>(
                &self,
                work: impl Future<Output = O> $(+ $send)? + 'static,
                policy: AktorJob,
                caller: &'static core::panic::Location<'static>,
                save: impl FnOnce(Result<O::Value, O::Error>) -> L $(+ $send)? + 'static,
                handover: Handover,
            )
            where
                O: AktorJobOutput<Form> + 'static,
                O::Error: 'static,
                O::Value: 'static,
                L: 'static,
            {
                let shared = Arc::new(Shared::new(policy, caller));

                match self.admission.admit_job(&shared, JobFrom::Member, |permit| {
                    let job = shared.run(work, self.owner.clone(), save, handover);
                    lock(&self.inbox).push(Tracked {
                        owner: self.owner.clone(),
                        shared: shared.clone(),
                        work: Some(Box::pin(job)),
                        permit: Some(permit),
                    });
                    self.pending.store(true, Ordering::Release);
                }) {
                    JobAdmission::Queued => {}
                    JobAdmission::Closing(rejected) => {
                        match policy {
                            AktorJob::DropAtStop => {}
                            AktorJob::FinishBeforeEnd => self.owner.refused(caller),
                        }

                        drop(rejected);
                    }
                }
            }
        }
    };
}
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
inside_spawn!(LocalWork);
#[cfg(all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")))]
inside_spawn!(SendWork, Send);
#[cfg(all(feature = "bevy", target_family = "wasm"))]
inside_spawn!(SendWork);

impl Shared {
    fn new(policy: AktorJob, caller: &'static core::panic::Location<'static>) -> Self {
        Self {
            policy,
            caller,
            result: Mutex::new(JobResult::Running),
            aborted: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            task: AtomicWaker::new(),
            joiner: AtomicWaker::new(),
        }
    }

    fn fail<R>(
        &self,
        owner: &JobOwner,
        cause: ErTree<crate::AktorFailureSource<()>>,
        in_report: impl FnOnce() -> R,
    ) -> Option<R> {
        let (delivery, kept) = owner.failed_keeping(cause, in_report);
        if let Some(admission) = owner.admission.upgrade() {
            admission.terminal.get_or_init(|| delivery.clone());
        }
        *lock(&self.result) = JobResult::Failed(delivery);
        kept
    }

    pub(crate) fn stop(&self) {
        self.aborted.store(true, Ordering::Release);
        self.task.wake();
    }

    pub(crate) fn cut(&self, owner: &JobOwner) {
        {
            let mut result = lock(&self.result);
            if self.aborted.load(Ordering::Acquire) || !matches!(*result, JobResult::Running) {
                return;
            }
            *result = JobResult::Cutting;
        }

        let delivery = owner.failed(er_new!(
            owner.source(AktorPhase::Background),
            crate::report::JobCut {
                spawned_at: self.caller
            }
        ));
        *lock(&self.result) = JobResult::Cut(delivery);

        self.aborted.store(true, Ordering::Release);
        self.wake_stopped(owner);
    }

    pub fn abandon(&self, owner: &JobOwner) {
        self.aborted.store(true, Ordering::Release);
        self.abandoned.store(true, Ordering::Release);
        self.wake_stopped(owner);
    }

    fn wake_stopped(&self, owner: &JobOwner) {
        for wake in [&self.task, &self.joiner] {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| wake.wake())) {
                owner.unwinding(payload);
            }
        }
    }

    fn mark_returned(&self) -> bool {
        let mut state = lock(&self.result);
        match *state {
            JobResult::Running => {
                *state = JobResult::Returned;
                true
            }
            JobResult::Returned | JobResult::Cutting | JobResult::Cut(_) | JobResult::Failed(_) => {
                false
            }
        }
    }

    fn run<O, Form: 'static, L, F, Save>(
        self: &Arc<Self>,
        work: F,
        owner: Arc<JobOwner>,
        save: Save,
        handover: Handover,
    ) -> impl Future<Output = ()> + use<O, Form, L, F, Save>
    where
        F: Future<Output = O> + 'static,
        Save: FnOnce(Result<O::Value, O::Error>) -> L,
        O: AktorJobOutput<Form> + 'static,
        O::Value: 'static,
        O::Error: 'static,
    {
        let job = self.clone();
        let finish = move |value: O| {
            let result = value.into_job();
            let running = job.mark_returned();

            match result {
                Ok(value) if running => drop(save(Ok(value))),
                Ok(_) => {}
                Err((error, report)) => {
                    let failed = JobFailed {
                        error_type: core::any::type_name::<O::Error>(),
                        spawned_at: job.caller,
                    };
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        failed.er_save("job", report)
                    );

                    match (handover, running) {
                        // For `WithReport` we only save errors that made it into the report.
                        // The return value of `save` has to drop outside the report lock.
                        #[cfg(aktor_dedicated)]
                        (Handover::WithReport, true) => {
                            drop(job.fail(&owner, failure, || save(Err(error))));
                        }
                        #[cfg(aktor_dedicated)]
                        (Handover::WithReport, false) => {
                            drop(owner.failed_keeping(failure, || save(Err(error))));
                        }
                        (Handover::Receipt, true) => {
                            job.fail(&owner, failure, || ());
                            drop(save(Err(error)));
                        }
                        (Handover::Receipt, false) => {
                            owner.failed(failure);
                        }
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

impl<T, E> AktorOwnerTask<T, E> {
    #[track_caller]
    fn new(policy: AktorJob) -> Self {
        Self {
            shared: Arc::new(Shared::new(policy, core::panic::Location::caller())),
            output: Arc::new(Mutex::new(JobOutput {
                value: None,
                error: None,
            })),
        }
    }

    pub fn abort(&self) {
        self.shared.stop();
    }

    fn is_finished(&self) -> bool {
        self.shared.finished.load(Ordering::Acquire)
    }
}
impl<T, E: 'static> Future for AktorOwnerTask<T, E> {
    type Output = Result<T, (AktorJobError<E>, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        self.shared.joiner.register(cx.waker());
        let result = lock(&self.shared.result);
        let abandoned = self.shared.abandoned.load(Ordering::Acquire);

        match &*result {
            JobResult::Cut(delivery) => {
                let delivery = delivery.clone();
                drop(result);
                return Poll::Ready(Err((AktorJobError::Unfinished, delivery.report())));
            }
            JobResult::Failed(delivery) if self.is_finished() || abandoned => {
                let delivery = delivery.clone();
                drop(result);

                let error = match lock(&self.output).error.take() {
                    Some(data) => AktorJobError::Application(data),
                    None => AktorJobError::Unfinished,
                };
                return Poll::Ready(Err((error, delivery.report())));
            }
            JobResult::Running | JobResult::Returned if self.is_finished() => {}
            JobResult::Running | JobResult::Returned | JobResult::Cutting if abandoned => {
                drop(result);
                return Poll::Ready(Err(refused(AktorJobError::Unfinished, self.shared.caller)));
            }
            JobResult::Running
            | JobResult::Returned
            | JobResult::Cutting
            | JobResult::Failed(_) => {
                return Poll::Pending;
            }
        }
        drop(result);

        let value = lock(&self.output).value.take();
        Poll::Ready(value.ok_or_else(|| refused(AktorJobError::Unfinished, self.shared.caller)))
    }
}

pub(crate) struct JobPanic {
    pub delivery: Delivery,
    pub payload: Box<dyn Any + Send>,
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
        let polled = catch_unwind(AssertUnwindSafe(|| {
            poll_turn(cx, Pin::new(work), turn, || {
                owner.kill.is_stopping()
                    || owner
                        .admission
                        .upgrade()
                        .is_none_or(|admission| admission.is_closed())
            })
        }));

        match polled {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(Some(()))) => Poll::Ready(()),
            Ok(Poll::Ready(None)) => {
                if self.shared.policy == AktorJob::FinishBeforeEnd && self.shared.mark_returned() {
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        crate::report::DEPENDENCY_STOPPED
                    );
                    self.shared.fail(owner, failure, || ());
                }
                Poll::Ready(())
            }
            Err(payload) => {
                let panic = crate::panic::panic_tree(&payload);
                let admission = owner.admission.upgrade();
                let delivery = owner.kill.record_loss(
                    AktorFailureInput::from_tree(er_new!(
                        owner.source(AktorPhase::Background),
                        panic
                    )),
                    owner.starting.load(Ordering::Acquire),
                    admission.as_ref().map(|mailbox| &mailbox.lost),
                    |_| {},
                );
                if let Some(admission) = admission {
                    admission.terminal.get_or_init(|| delivery.clone());
                }
                {
                    let mut state = lock(&self.shared.result);
                    if matches!(*state, JobResult::Running) {
                        *state = JobResult::Failed(delivery.clone());
                    }
                }
                std::panic::resume_unwind(Box::new(JobPanic { delivery, payload }));
            }
        }
    }
}
impl<W> Drop for Tracked<W> {
    fn drop(&mut self) {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(self.work.take()))) {
            self.owner.unwinding(payload);
        }

        drop(self.permit.take());
        {
            let mut result = lock(&self.shared.result);
            if matches!(*result, JobResult::Running) {
                *result = JobResult::Returned;
            }
            self.shared.finished.store(true, Ordering::Release);
        }

        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.shared.joiner.wake())) {
            self.owner.unwinding(payload);
        }
    }
}

impl<W: Work> Spawned<W> {
    pub fn new(
        admission: Arc<Admission>,
        external: Arc<External>,
        owner: Arc<JobOwner>,
        #[cfg(aktor_dedicated)] retire: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            running: FuturesUnordered::new(),
            external,
            wake: None,
            context: Arc::new(Context {
                owner,
                admission,
                pending: AtomicBool::new(false),
                inbox: Mutex::new(Vec::new()),
                #[cfg(aktor_dedicated)]
                retire,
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
                AktorJob::DropAtStop,
                core::panic::Location::caller(),
            )),
            permit: None,
        };
        self.running.push(Running::Inside(job, Turn::default()));
    }

    pub fn wake_jobs(&self) {
        // A dead call can't wake its job, and FuturesUnordered only polls jobs that wake.
        for job in self.running.iter() {
            job.shared().task.wake();
        }
    }

    pub fn stop(&mut self) {
        self.collect();
        for job in self.running.iter() {
            let shared = job.shared();
            match shared.policy {
                AktorJob::DropAtStop => shared.stop(),
                AktorJob::FinishBeforeEnd => shared.task.wake(),
            }
        }
    }

    pub async fn drain(&mut self) -> Option<Box<dyn Any + Send>> {
        poll_fn(|cx| match self.poll_serve(cx) {
            Poll::Ready(payload) => Poll::Ready(Some(payload)),
            Poll::Pending if self.running.is_empty() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
        .await
    }

    pub fn serve(&mut self) -> impl Future<Output = Box<dyn Any + Send>> + '_ {
        poll_fn(move |cx| self.poll_serve(cx))
    }

    pub fn poll_serve(&mut self, cx: &mut TaskContext<'_>) -> Poll<Box<dyn Any + Send>> {
        if self
            .wake
            .as_ref()
            .is_none_or(|wake| !waker::same(wake, cx.waker()))
        {
            let wake = Arc::new(cx.waker().clone());
            lock(&self.external.inbox).wake = Arc::downgrade(&wake);
            self.wake = Some(wake);
        }

        for _ in 0..32 {
            if !self.collect() && self.running.is_empty() {
                return Poll::Pending;
            }

            let polled = catch_unwind(AssertUnwindSafe(|| self.running.poll_next_unpin(cx)));

            match polled {
                Ok(Poll::Ready(Some(()))) => continue,
                Ok(Poll::Pending | Poll::Ready(None)) => {
                    if !self.collect() {
                        return Poll::Pending;
                    }
                }
                Err(payload) => return Poll::Ready(payload),
            }
        }

        cx.waker().wake_by_ref();
        Poll::Pending
    }

    fn collect(&mut self) -> bool {
        let mut added = false;
        if self.external.pending.load(Ordering::Acquire)
            && self.external.pending.swap(false, Ordering::AcqRel)
        {
            let mut inbox = lock(&self.external.inbox);
            added |= !inbox.jobs.is_empty();
            self.running.extend(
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
            self.running.extend(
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

        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.context.admission.shutdown())) {
            self.context.owner.unwinding(payload);
        }
        self.collect();
        let running = core::mem::take(&mut self.running);
        let mut first = None;

        // Catch drops per job so one panic doesn't skip the rest or double panic.
        for work in running {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(work))) {
                match (&mut first, thread::panicking()) {
                    (None, false) => {
                        first = Some(crate::panic::Failure {
                            payload,
                            later: Vec::new(),
                        })
                    }
                    (Some(failure), false) => failure.push(payload),
                    (_, true) => self.context.owner.unwinding(payload),
                }
            }
        }

        if let Some(failure) = first {
            if failure.later.is_empty() {
                std::panic::resume_unwind(failure.payload);
            }
            std::panic::resume_unwind(Box::new(failure));
        }
    }
}

pub fn scoped<W: Work, F: Future>(context: Arc<Context<W>>, future: F) -> Scoped<W, F> {
    Scoped {
        context: Some(context),
        stays: false,
        future,
    }
}

struct Polling(bool);
impl Drop for Polling {
    fn drop(&mut self) {
        POLLING.set(self.0);
    }
}

struct Visible {
    previous: Option<Active>,
}
impl Visible {
    fn enter<W: Work>(context: Option<Arc<Context<W>>>) -> Self {
        Self {
            previous: ACTIVE.with(|active| active.replace(context.map(W::active))),
        }
    }

    fn leave<W: Work>(mut self) -> Option<Arc<Context<W>>> {
        let ours = ACTIVE.with(|active| active.replace(self.previous.take()));

        core::mem::forget(self);
        ours.and_then(W::context)
    }
}
impl Drop for Visible {
    fn drop(&mut self) {
        let previous = self.previous.take();

        let ours = ACTIVE.with(|active| active.replace(previous));
        drop(ours);
    }
}

impl<W: Work, F: Future> Future for Scoped<W, F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<F::Output> {
        let this = self.project();

        if W::STAYS {
            if let Some(context) = this.context.take() {
                let previous = ACTIVE.with(|active| active.replace(Some(W::active(context))));

                *this.stays = true;
                drop(previous);
            }

            let _polling = Polling(POLLING.replace(true));

            return this.future.poll(cx);
        }

        let visible = Visible::enter(this.context.take());
        let polled = this.future.poll(cx);

        *this.context = visible.leave();
        polled
    }
}
