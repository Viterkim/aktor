mod impls;
mod stopping;
pub use stopping::{NativeStopGuard, NativeStopping};

use crate::AktorFailureInput;
use crate::queue::{Admission, JobAdmission, JobFrom, JobPermit};
use crate::types::output::JobFailed;
use crate::{AktorJob, AktorJobError, AktorJobOutput, AktorPhase, Delivery};
use alloc::{boxed::Box, vec::Vec};
use core::{
    convert::Infallible,
    future::{Future, poll_fn},
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context as TaskContext, Poll},
};
use er::*;
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered, task::AtomicWaker};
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
    // A thread actor stays in ACTIVE for its whole thread; this distinguishes polling it from unrelated Tokio tasks on that thread.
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
    inbox: parking_lot::Mutex<Vec<Tracked<W>>>,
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
    fn source(&self, phase: AktorPhase) -> crate::AktorFailureSource<()> {
        crate::AktorFailureSource::actor((), self.name.clone(), self.kind, phase)
    }

    fn failed(&self, failure: ErTree<crate::AktorFailureSource<()>>) -> Delivery {
        self.kill.record_failure(
            AktorFailureInput::from_tree(failure),
            self.starting.load(Ordering::Acquire),
            |_| {},
        )
    }

    /// Records the failure and runs `in_report` with it as one decision, see `record_keeping`.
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

    fn unwinding(&self, payload: Box<dyn Any + Send>) {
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
    output: Arc<parking_lot::Mutex<JobOutput<T, E>>>,
}

struct JobOutput<T, E> {
    value: Option<T>,
    error: Option<E>,
}

pub(crate) struct Shared {
    pub(crate) policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
    result: parking_lot::Mutex<JobResult>,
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

type ExternalWork = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Default)]
pub(crate) struct External {
    pub owner: std::sync::OnceLock<Arc<JobOwner>>,
    inbox: parking_lot::Mutex<Vec<Tracked<ExternalWork>>>,
    wake: AtomicWaker,
    pending: AtomicBool,
}

enum Running<W> {
    Inside(Tracked<W>),
    Outside(Tracked<ExternalWork>),
}
impl<W> Running<W> {
    fn shared(&self) -> &Shared {
        match self {
            Self::Inside(job) => &job.shared,
            Self::Outside(job) => &job.shared,
        }
    }
}
impl<W: Work> Future for Running<W> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        match self.get_mut() {
            Self::Inside(job) => Pin::new(job).poll(cx),
            Self::Outside(job) => Pin::new(job).poll(cx),
        }
    }
}

pub struct Spawned<W: Work> {
    running: FuturesUnordered<Running<W>>,
    external: Arc<External>,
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
pub fn aktor_spawn<O, E>(work: impl Future<Output = O> + Send + 'static, policy: AktorJob)
where
    O: AktorJobOutput<E> + 'static,
    E: 'static,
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

/// Where a failed job's typed error goes. A receipt always gets it, a runner's product only
/// when the failure made it into the close report.
#[derive(Clone, Copy)]
pub enum Handover {
    Receipt,
    #[cfg(aktor_dedicated)]
    WithReport,
}

/// `save` gets the job's value or typed error. Whatever it returns is dropped after the report's
/// lock, a job with nowhere to put its error hands it back.
#[track_caller]
pub fn spawn<O, E, L>(
    work: impl Future<Output = O> + Send + 'static,
    policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
    save: impl FnOnce(Result<O::Value, E>) -> L + Send + 'static,
    handover: Handover,
) where
    O: AktorJobOutput<E> + 'static,
    E: 'static,
    L: 'static,
    O::Value: 'static,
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
pub fn aktor_spawn_local<O, E>(work: impl Future<Output = O> + 'static, policy: AktorJob)
where
    O: AktorJobOutput<E> + 'static,
    E: 'static,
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
pub fn spawn_local<O, E, L>(
    work: impl Future<Output = O> + 'static,
    policy: AktorJob,
    caller: &'static core::panic::Location<'static>,
    save: impl FnOnce(Result<O::Value, E>) -> L + 'static,
    handover: Handover,
) where
    O: AktorJobOutput<E> + 'static,
    E: 'static,
    L: 'static,
    O::Value: 'static,
{
    if let Some(Active::Local(context)) = ACTIVE.with(|active| active.borrow().clone())
        && POLLING.get()
    {
        return context.spawn(work, policy, caller, save, handover);
    }

    panic!("aktor_spawn_local needs a running actor on a dedicated thread")
}

/// The running native owner's stop signal, `None` outside one.
pub fn native_stopping() -> Option<NativeStopping> {
    ACTIVE.with(|active| active.borrow().as_ref().and_then(Active::stopping))
}

/// Retire the running actor from `start`, a call, or spawned work. Starts group shutdown, drops
/// queued calls, and runs `end` after the current turn. Only `AktorWork` does this, a user closes
/// through `close_now()` or by the work returning.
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
            fn spawn<O, E, L>(
                &self,
                work: impl Future<Output = O> $(+ $send)? + 'static,
                policy: AktorJob,
                caller: &'static core::panic::Location<'static>,
                save: impl FnOnce(Result<O::Value, E>) -> L $(+ $send)? + 'static,
                handover: Handover,
            )
            where
                O: AktorJobOutput<E> + 'static,
                E: 'static,
                L: 'static,
                O::Value: 'static,
            {
                let shared = Arc::new(Shared::new(policy, caller));

                match self.admission.admit_job(&shared, JobFrom::Member, |permit| {
                    let job = shared.run(work, self.owner.clone(), save, handover);
                    self.inbox.lock().push(Tracked {
                        owner: self.owner.clone(),
                        shared: shared.clone(),
                        work: Some(Box::pin(job)),
                        permit: Some(permit),
                    });
                    self.pending.store(true, Ordering::Release);
                }) {
                    JobAdmission::Queued => {}
                    // Work handed in during close is dropped. A write marked must finish still
                    // gets its line in the report, nothing else would say it never ran.
                    JobAdmission::Closing => match policy {
                        AktorJob::DropAtStop => {}
                        AktorJob::FinishBeforeEnd => {
                            self.owner.failed(er_new!(
                                self.owner.source(AktorPhase::Background),
                                crate::report::JobRefused { spawned_at: caller }
                            ));
                        }
                    },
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
            result: parking_lot::Mutex::new(JobResult::Running),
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
        *self.result.lock() = JobResult::Failed(delivery);
        kept
    }

    pub(crate) fn stop(&self) {
        self.aborted.store(true, Ordering::Release);
        self.task.wake();
    }

    pub(crate) fn cut(&self, owner: &JobOwner) {
        {
            let mut result = self.result.lock();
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
        *self.result.lock() = JobResult::Cut(delivery);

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
}

impl Shared {
    fn run<O, E, L, F, Save>(
        self: &Arc<Self>,
        work: F,
        owner: Arc<JobOwner>,
        save: Save,
        handover: Handover,
    ) -> impl Future<Output = ()> + use<O, E, L, F, Save>
    where
        F: Future<Output = O> + 'static,
        Save: FnOnce(Result<O::Value, E>) -> L,
        O: AktorJobOutput<E> + 'static,
        O::Value: 'static,
        E: 'static,
    {
        let job = self.clone();
        work.map(move |value| {
            let result = value.into_job();
            let running = {
                let mut state = job.result.lock();
                match *state {
                    JobResult::Running => {
                        *state = JobResult::Returned;
                        true
                    }
                    JobResult::Returned
                    | JobResult::Cutting
                    | JobResult::Cut(_)
                    | JobResult::Failed(_) => false,
                }
            };

            match result {
                Ok(value) if running => drop(save(Ok(value))),
                Ok(_) => {}
                Err((error, report)) => {
                    // The report names the error's type, the error itself goes on as it is.
                    let failed = JobFailed {
                        error_type: core::any::type_name::<E>(),
                    };
                    let failure = er_new!(
                        owner.source(AktorPhase::Background),
                        failed.er_save("job", report)
                    );

                    match (handover, running) {
                        // The error only goes on when its failure made it into the report, even
                        // for a job already cut. Both are decided under the lock the report
                        // freezes with, a late failure keeps nothing. What save leaves over is
                        // dropped here, outside that lock.
                        #[cfg(aktor_dedicated)]
                        (Handover::WithReport, true) => {
                            drop(job.fail(&owner, failure, || save(Err(error))));
                        }
                        #[cfg(aktor_dedicated)]
                        (Handover::WithReport, false) => {
                            drop(owner.failed_keeping(failure, || save(Err(error))));
                        }
                        // A receipt keeps its typed error whatever the report's state.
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
        })
    }
}

impl<T, E> AktorOwnerTask<T, E> {
    #[track_caller]
    fn new(policy: AktorJob) -> Self {
        Self {
            shared: Arc::new(Shared::new(policy, core::panic::Location::caller())),
            output: Arc::new(parking_lot::Mutex::new(JobOutput {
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
        let result = self.shared.result.lock();
        let abandoned = self.shared.abandoned.load(Ordering::Acquire);

        match &*result {
            JobResult::Cut(delivery) => {
                return Poll::Ready(Err((AktorJobError::Unfinished, delivery.report())));
            }
            JobResult::Failed(delivery) if self.is_finished() || abandoned => {
                let error = match self.output.lock().error.take() {
                    Some(data) => AktorJobError::Application(data),
                    None => AktorJobError::Unfinished,
                };
                return Poll::Ready(Err((error, delivery.report())));
            }
            JobResult::Running | JobResult::Returned if self.is_finished() => {}
            JobResult::Running | JobResult::Returned | JobResult::Cutting if abandoned => {
                return Poll::Ready(Err(AktorJobError::Unfinished.into()));
            }
            JobResult::Running
            | JobResult::Returned
            | JobResult::Cutting
            | JobResult::Failed(_) => {
                return Poll::Pending;
            }
        }
        drop(result);

        Poll::Ready(
            self.output
                .lock()
                .value
                .take()
                .ok_or_else(|| AktorJobError::Unfinished.into()),
        )
    }
}

pub(crate) struct JobPanic {
    pub delivery: Delivery,
    pub payload: Box<dyn Any + Send>,
}

impl<W: Future<Output = ()> + Unpin> Future for Tracked<W> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        let this = self.get_mut();

        this.shared.task.register(cx.waker());

        if this.shared.aborted.load(Ordering::Acquire) {
            return Poll::Ready(());
        }

        match &mut this.work {
            Some(work) => match catch_unwind(AssertUnwindSafe(|| Pin::new(work).poll(cx))) {
                Ok(polled) => polled,
                Err(payload) => {
                    let panic = crate::panic::panic_tree(&payload);
                    let admission = this.owner.admission.upgrade();
                    let delivery = this.owner.kill.record_loss(
                        AktorFailureInput::from_tree(er_new!(
                            crate::AktorFailureSource::Actor {
                                id: (),
                                name: this.owner.name.clone(),
                                kind: this.owner.kind,
                                phase: AktorPhase::Background,
                            },
                            panic
                        )),
                        this.owner.starting.load(Ordering::Acquire),
                        admission.as_ref().map(|mailbox| &mailbox.lost),
                        |_| {},
                    );
                    if let Some(admission) = admission {
                        admission.terminal.get_or_init(|| delivery.clone());
                    }
                    {
                        let mut state = this.shared.result.lock();
                        if matches!(*state, JobResult::Running) {
                            *state = JobResult::Failed(delivery.clone());
                        }
                    }
                    std::panic::resume_unwind(Box::new(JobPanic { delivery, payload }));
                }
            },
            None => Poll::Ready(()),
        }
    }
}
impl<W> Drop for Tracked<W> {
    fn drop(&mut self) {
        let dropped = catch_unwind(AssertUnwindSafe(|| drop(self.work.take())));
        drop(self.permit.take());
        {
            let mut result = self.shared.result.lock();
            if matches!(*result, JobResult::Running) {
                *result = JobResult::Returned;
            }
            self.shared.finished.store(true, Ordering::Release);
        }
        let wake = catch_unwind(AssertUnwindSafe(|| self.shared.joiner.wake()));

        let first = match (dropped, wake) {
            (Ok(()), Ok(())) => return,
            (Err(payload), Ok(())) | (Ok(()), Err(payload)) => payload,
            (Err(payload), Err(wake)) => Box::new(crate::panic::Failure {
                payload,
                later: vec![wake],
            }),
        };

        if thread::panicking() {
            self.owner.unwinding(first);
        } else {
            std::panic::resume_unwind(first);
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
            context: Arc::new(Context {
                owner,
                admission,
                pending: AtomicBool::new(false),
                inbox: parking_lot::Mutex::new(Vec::new()),
                #[cfg(aktor_dedicated)]
                retire,
            }),
        }
    }

    pub fn context(&self) -> Arc<Context<W>> {
        self.context.clone()
    }

    pub fn start(&mut self, work: W) {
        self.running.push(Running::Inside(Tracked {
            owner: self.context.owner.clone(),
            work: Some(work),
            shared: Arc::new(Shared::new(
                AktorJob::DropAtStop,
                core::panic::Location::caller(),
            )),
            permit: None,
        }));
    }

    pub fn stop(&mut self) {
        self.collect();
        for job in self.running.iter() {
            if job.shared().policy == AktorJob::DropAtStop {
                job.shared().stop();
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

    /// Never finishes unless spawned work panics, then it returns that panic.
    pub fn serve(&mut self) -> impl Future<Output = Box<dyn Any + Send>> + '_ {
        poll_fn(move |cx| self.poll_serve(cx))
    }

    /// Each poll starts new work and gives woken work its turn, up to a budget so a chain of
    /// ready work can't keep calls and shutdown waiting.
    pub fn poll_serve(&mut self, cx: &mut TaskContext<'_>) -> Poll<Box<dyn Any + Send>> {
        self.external.wake.register(cx.waker());
        for _ in 0..32 {
            if !self.collect() && self.running.is_empty() {
                return Poll::Pending;
            }

            let polled = catch_unwind(AssertUnwindSafe(|| self.running.poll_next_unpin(cx)));

            match polled {
                Ok(Poll::Ready(Some(()))) => continue,
                // Work spawned during those polls gets its first turn now, not on the next wake.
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
            let mut inbox = self.external.inbox.lock();
            added |= !inbox.is_empty();
            self.running.extend(inbox.drain(..).map(Running::Outside));
        }
        if self.context.pending.load(Ordering::Acquire)
            && self.context.pending.swap(false, Ordering::AcqRel)
        {
            let mut inbox = self.context.inbox.lock();
            added |= !inbox.is_empty();
            self.running.extend(inbox.drain(..).map(Running::Inside));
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

        // One panicking drop can't keep the others from running, or abort a thread that's
        // already unwinding.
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
