use super::*;
use crate::group::failures::FailureReport;
#[cfg(not(target_family = "wasm"))]
use crate::group::shutdown::wait_until;
#[cfg(aktor_browser_threads)]
use crate::js::JsData;
use crate::{
    AktorAt,
    group::shutdown::timer_at,
    group::{WeakKill, shutdown_deadline},
    lock::{self, lock},
    panic::{caught, panic_report},
    report::{NotDone, Verdict, text},
    slot::{Bell, StopBells},
    waker::{Payload, wake_all, with_panic_handler},
};
use core::{
    future::{Future, poll_fn},
    pin::{Pin, pin},
    sync::atomic::Ordering,
    task::{Context, Poll, ready},
};
use er::*;
#[cfg(not(target_family = "wasm"))]
use std::thread::Builder;

const STARTED: u8 = 1;
const RETURNED: u8 = 2;
const ENDING: u8 = 4;

impl Work {
    pub fn new(
        name: String,
        kind: AktorExecution,
        rules: WorkRules,
        caller: &'static Location<'static>,
        kill: Option<&crate::AktorKillSwitch>,
    ) -> Arc<Self> {
        let WorkRules {
            stops,
            if_it_ends,
            at_stop,
            blind,
        } = rules;
        let app = kill.map(crate::AktorKillSwitch::app);

        Arc::new(Self {
            name,
            kind,
            id: kill.map_or_else(crate::ActorId::next, crate::AktorKillSwitch::actor_id),
            caller,
            stops,
            if_it_ends,
            group: lock::new(kill.map(crate::AktorKillSwitch::downgrade)),
            app: app.as_ref().map(crate::AktorKillSwitch::downgrade),
            app_line: app.and_then(|app| app.started_line()),
            at_stop,
            blind,
            #[cfg(any(aktor_dedicated, aktor_browser_threads))]
            blocking: AtomicBool::new(false),
            abort_reason: lock::new(None),
            timeout_reported: AtomicBool::new(false),
            settled: AtomicBool::new(false),
            ending: SetOnce::default(),
            joined: AtomicBool::new(false),
            stop: StopFlag::default(),
            finished: StopFlag::default(),
            at_cut: StopFlag::default(),
            #[cfg(not(target_family = "wasm"))]
            callbacks_finished: StopFlag::default(),
            body: AtomicU8::new(0),
            cut_observed: AtomicBool::new(false),
            times: lock::new(None),
            #[cfg(aktor_dedicated)]
            timing: Default::default(),
            #[cfg(aktor_browser_threads)]
            worker_crash: Default::default(),
            report: lock::new(String::new()),
            stop_bells: StopBells::new(),
            #[cfg(not(target_family = "wasm"))]
            threads: lock::new(Vec::new()),
            #[cfg(not(target_family = "wasm"))]
            retry_join: AtomicBool::new(false),
            #[cfg(aktor_dedicated)]
            deferred_shutdowns: lock::new(Vec::new()),
        })
    }

    pub fn group(&self) -> Option<crate::AktorKillSwitch> {
        lock(&self.group).as_ref()?.upgrade()
    }

    #[cfg(aktor_browser_threads)]
    pub fn weak_group(&self) -> Option<WeakKill> {
        lock(&self.group).clone()
    }

    pub fn move_to(&self, app: &crate::AktorKillSwitch) {
        *lock(&self.group) = Some(app.downgrade());
    }

    pub fn current() -> Option<Arc<Self>> {
        Self::with_current(|work| work.cloned())
    }

    // Never run user code here. `with_work` temporarily clears `CURRENT`.
    fn with_current<T>(run: impl FnOnce(Option<&Arc<Self>>) -> T) -> T {
        with_work(&CURRENT, |work| run(work.filter(|_| !in_actor())))
    }

    pub fn current_is_cut() -> bool {
        Self::with_current(|work| work.is_some_and(|work| work.is_cut()))
    }

    pub fn enter(self: &Arc<Self>) -> Inside {
        Inside {
            outer: swap(&CURRENT, Some(self.clone())),
            #[cfg(any(aktor_threads, feature = "bevy"))]
            _actor: crate::owner_tasks::suspend_actor(),
            #[cfg(feature = "local")]
            _local: crate::stopping::suspend_actor(),
        }
    }

    pub fn current_callback() -> Option<Arc<Self>> {
        with_work(&CALLBACK, |work| work.cloned())
    }

    pub fn with_callback<R>(self: &Arc<Self>, action: impl FnOnce() -> R) -> R {
        let _callback = self.enter_callback();
        let work = self.clone();
        with_panic_handler(move |payload| work.caught(payload), action)
    }

    pub fn enter_callback(self: &Arc<Self>) -> impl Drop + use<> {
        CallbackGuard(swap(&CALLBACK, Some(self.clone())))
    }

    #[cfg(aktor_dedicated)]
    pub fn blocking_shutdown(closing: &crate::AktorKillSwitch) -> Option<Arc<Self>> {
        let work = Self::current_context().filter(|work| !work.cant_wait())?;
        let owner = work.group()?;

        (owner.same_group(closing) || owner.app().same_group(closing)).then_some(work)
    }

    #[cfg(aktor_dedicated)]
    pub fn take_deferred_shutdown() -> Option<CloseFuture<()>> {
        let work = Self::current_context()?;
        lock(&work.deferred_shutdowns).pop()
    }

    #[cfg(aktor_dedicated)]
    fn take_deferred_shutdowns(&self) -> Vec<CloseFuture<()>> {
        core::mem::take(&mut *lock(&self.deferred_shutdowns))
    }

    #[cfg(aktor_dedicated)]
    pub fn defer_shutdown(&self, closing: CloseFuture<()>) -> Option<CloseFuture<()>> {
        let mut deferred_shutdowns = lock(&self.deferred_shutdowns);
        if self.is_finished() {
            return Some(closing);
        }

        deferred_shutdowns.push(closing);
        None
    }

    pub fn is_in(&self, group: &crate::AktorKillSwitch) -> bool {
        self.group().is_some_and(|owner| owner.same_group(group))
    }

    pub fn try_start(self: &Arc<Self>) -> bool {
        if self.stopped_early()
            || self
                .body
                .compare_exchange(0, STARTED, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return false;
        }

        // Catch a stop queued before `MustStart` began. Later stops see STARTED under this lock.
        if self.at_stop == AktorAtStop::MustStart && lock(&self.times).is_some() {
            self.cut();
        }
        true
    }

    pub fn has_run(&self) -> bool {
        self.body.load(Ordering::Acquire) & STARTED != 0
    }

    pub fn mark_returned(&self) {
        self.body.fetch_or(RETURNED, Ordering::Release);
    }

    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    pub fn block(&self) {
        self.blocking.store(true, Ordering::Relaxed);
    }

    #[cfg(any(aktor_dedicated, aktor_browser_threads))]
    pub fn blocks(&self) -> bool {
        self.blocking.load(Ordering::Relaxed)
    }
    #[cfg(not(any(aktor_dedicated, aktor_browser_threads)))]
    pub fn blocks(&self) -> bool {
        false
    }

    fn is_blocking_wait(&self) -> bool {
        #[cfg(aktor_dedicated)]
        if crate::turn::Turn::is_blocked() {
            return true;
        }

        self.blocks()
    }

    #[cfg(aktor_browser_threads)]
    #[track_caller]
    pub fn needs_event_loop(message: &str) {
        if Self::current().is_some_and(|work| work.blocks()) {
            crate::js::refuse(message);
        }
    }

    pub fn until_cut(self: &Arc<Self>) -> UntilCut {
        UntilCut {
            work: self.clone(),
            stopping: None,
            cutting: None,
            timer: None,
        }
    }

    pub async fn unless_cut<F: Future>(wait: F) -> Option<F::Output> {
        let mut wait = pin!(wait);
        let mut cut = None::<UntilCut>;

        poll_fn(|cx| {
            if let Some(cut) = Self::poll_cut(cut.is_some()) {
                return cut.map(|()| None);
            }
            if let Poll::Ready(value) = wait.as_mut().poll(cx) {
                return Poll::Ready(Some(value));
            }

            let Some(work) = Self::current() else {
                cut = None;
                return Poll::Pending;
            };

            let cut = match &mut cut {
                Some(cut) if Arc::ptr_eq(&cut.work, &work) => cut,
                cut => cut.insert(work.until_cut()),
            };
            ready!(Pin::new(cut).poll(cx));
            work.cut_observed.store(true, Ordering::Relaxed);
            Poll::Ready(None)
        })
        .await
    }

    pub async fn unless_stopped<F: Future>(bell: &Arc<Bell>, wait: F) -> Option<F::Output> {
        let mut wait = pin!(wait);
        let mut waited = false;

        poll_fn(|cx| {
            if let Some(cut) = Self::poll_cut(waited) {
                return cut.map(|()| None);
            }
            if let Poll::Ready(value) = wait.as_mut().poll(cx) {
                return Poll::Ready(Some(value));
            }

            Self::with_current(|work| {
                waited = work.is_some();
                let Some(work) = work else {
                    return Poll::Pending;
                };
                work.stop_bells.register(bell);
                if !work.stop.is_stopping() {
                    return Poll::Pending;
                }

                if work.is_cut() {
                    work.cut_observed.store(true, Ordering::Relaxed);
                }
                Poll::Ready(None)
            })
        })
        .await
    }

    fn poll_cut(waited: bool) -> Option<Poll<()>> {
        Self::with_current(|work| {
            let work = work.filter(|work| work.is_cut())?;
            let first = !work.cut_observed.swap(true, Ordering::Relaxed);

            // A loop ignoring `Stopped` would spin forever if every new async wait returned immediately.
            if first || waited || work.is_blocking_wait() {
                Some(Poll::Ready(()))
            } else {
                Some(Poll::Pending)
            }
        })
    }

    pub(crate) fn set_ending(&self, ending: Weak<Ending>) {
        self.ending.get_or_init(|| ending);
    }

    pub fn mark_end_started(&self) {
        self.body.fetch_or(ENDING, Ordering::AcqRel);
    }

    pub fn end_started(&self) -> bool {
        self.body.load(Ordering::Acquire) & ENDING != 0
    }

    pub fn mark_timeout(&self) -> bool {
        !self.timeout_reported.swap(true, Ordering::Relaxed)
    }

    pub fn hangs(&self) -> bool {
        !self.is_joined() && (!self.cant_wait() || self.timeout_reported.load(Ordering::Relaxed))
    }

    pub fn is_settled(&self) -> bool {
        self.settled.load(Ordering::Acquire)
    }

    pub fn asked_to_stop(&self) -> bool {
        match self.group() {
            Some(owner) if owner.is_closing() => owner.asked_to_stop(),
            Some(_) | None => self.stop.is_stopping() && self.abort_reason().is_none(),
        }
    }

    #[cfg(aktor_threads)]
    pub(crate) fn pool(&self) -> Pool {
        // A read we can leave behind mustn't keep a final write from starting.
        let plain = self.blocks();
        #[cfg(aktor_dedicated)]
        let plain = plain || self.slow();
        match (plain, self.leaves_body()) {
            (false, false) => Pool::Wait,
            (false, true) => Pool::Leave,
            (true, false) => Pool::PlainWait,
            (true, true) => Pool::PlainLeave,
        }
    }

    pub fn leaves_body(&self) -> bool {
        match self.at_stop {
            AktorAtStop::CantStop => true,
            AktorAtStop::CanBeCut | AktorAtStop::MustStart => self.blind,
            AktorAtStop::MustFinish => false,
        }
    }

    pub fn cant_wait(&self) -> bool {
        let must_start = self.at_stop == AktorAtStop::MustStart && !self.has_run();

        self.leaves_body()
            && !must_start
            && (!self.end_started() || self.is_settled() || self.is_finished())
    }

    pub async fn wait_for_start(&self) {
        if self.leaves_body() {
            let started = core::pin::pin!(self.at_cut.stopped());
            let finished = core::pin::pin!(self.finished.stopped());
            futures_util::future::select(started, finished).await;
        }
    }

    pub fn current_context() -> Option<Arc<Self>> {
        Self::current()
            .or_else(Self::current_callback)
            .or_else(|| with_work(&THREAD, |work| work.cloned()))
    }

    #[cfg(aktor_tokio)]
    pub fn set_thread(self: &Arc<Self>) {
        drop(swap(&THREAD, Some(self.clone())));
    }

    #[cfg(aktor_tokio)]
    pub fn clear_thread() {
        drop(swap(&THREAD, None));
    }

    #[cfg(aktor_dedicated)]
    pub fn enter_thread(self: &Arc<Self>) -> ThreadGuard {
        ThreadGuard(swap(&THREAD, Some(self.clone())))
    }

    pub fn request_stop(self: &Arc<Self>) {
        self.stop(false);
    }

    pub fn stopped_early(self: &Arc<Self>) -> bool {
        let owner = lock(&self.group).as_ref().map(WeakKill::upgrade);
        if owner.is_some_and(|group| group.is_none_or(|kill| kill.is_closing())) {
            self.request_stop();
        }
        self.is_cut() || self.is_finished()
    }

    pub fn reject_start(self: &Arc<Self>) {
        *lock(&self.abort_reason) = Some(WorkAbort::OwnerClosed);
        self.cut();
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn starter_crashed(self: &Arc<Self>, crash: &JsData) {
        if self.end_started() {
            return;
        }

        if !self.stop.is_stopping() {
            *lock(&self.abort_reason) = Some(WorkAbort::StarterCrashed(crash.to_string()));
        }
        self.request_stop();
    }

    pub fn abort_reason(&self) -> Option<WorkAbort> {
        lock(&self.abort_reason).clone()
    }

    pub fn owner_closed(&self) -> bool {
        *lock(&self.abort_reason) == Some(WorkAbort::OwnerClosed)
    }

    pub fn cut(self: &Arc<Self>) {
        self.stop(true);
    }

    fn stop(self: &Arc<Self>, force: bool) {
        let deadline = self.group().and_then(|group| {
            if group.is_stopping() {
                return group.deadline();
            }

            group
                .grace()
                .map(|grace| shutdown_deadline(Instant::now(), grace))
        });

        let cut_now = {
            let app = self.app.as_ref().and_then(WeakKill::upgrade);
            let mut times = lock(&self.times);
            let times = times.get_or_insert_with(|| StopTimes {
                requested_at: app
                    .as_ref()
                    .map_or_else(Instant::now, |app| app.stop_time()),
                deadline: None,
                cut: None,
            });

            if let Some(deadline) = deadline {
                let earliest = times.deadline.map_or(deadline, |old| old.min(deadline));
                times.deadline = Some(earliest);
            }

            let now = Instant::now();
            let cut = match self.at_stop {
                _ if force => Some(now),
                AktorAtStop::MustStart => self.has_run().then_some(now),
                AktorAtStop::MustFinish => times.deadline,
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => Some(now),
            };
            if let Some(cut) = cut {
                times.cut = Some(times.cut.map_or(cut, |old| old.min(cut)));
            }
            times.cut.is_some_and(|cut| cut <= now)
        };

        if let Some(wakers) = self.stop.close() {
            if self.leaves_body() {
                self.leave_worker();
            }
            #[cfg(aktor_dedicated)]
            if self.has_run()
                && self.timing.get().is_some()
                && let Some(app) = self.app.as_ref().and_then(WeakKill::upgrade)
            {
                app.wake_on_stop(self.pool());
            }
            wake_all(wakers, |payload| self.caught(payload));

            #[cfg(not(target_family = "wasm"))]
            self.start_callbacks();
            #[cfg(target_family = "wasm")]
            if self.is_joined() && self.stop.has_callbacks() {
                let work = self.clone();
                wasm_bindgen_futures::spawn_local(async move { work.run_callbacks() });
            }
        }

        if cut_now {
            self.at_cut.raise(|payload| self.caught(payload));
            #[cfg(aktor_dedicated)]
            if self.timing.get().is_some()
                && !self.has_run()
                && let Some(app) = self.app.as_ref().and_then(WeakKill::upgrade)
            {
                app.cancel_task(self.id);
            }
        }
        self.stop_bells.wake_all(|payload| self.caught(payload));

        #[cfg(not(target_family = "wasm"))]
        if self.retry_join.swap(false, Ordering::AcqRel)
            && let Err(error) = crate::group::start_reaper(|| {})
        {
            self.retry_join.store(true, Ordering::Release);
            self.report_failure(er_new!(self.source(AktorAt::Drop), error).er_at(self.caller));
        }
    }

    pub fn is_cut(&self) -> bool {
        self.stop.is_stopping() && self.cut_at().is_some_and(|cut| cut <= Instant::now())
    }

    pub fn cut_at(&self) -> Option<Instant> {
        lock(&self.times).and_then(|times| times.cut)
    }

    pub fn deadline(&self) -> Option<Instant> {
        lock(&self.times).and_then(|times| times.deadline)
    }

    #[cfg(not(target_family = "wasm"))]
    fn start_callbacks(self: &Arc<Self>) {
        if !self.stop.has_callbacks() {
            self.callbacks_finished
                .raise(|payload| self.caught(payload));
            return;
        }

        let work = self.clone();
        let mut threads = lock(&self.threads);
        let callbacks = Builder::new()
            .name("aktor stop callbacks".into())
            .spawn(move || work.run_callbacks());
        match callbacks {
            Ok(thread) if self.is_finished() || self.is_joined() => drop(thread),
            Ok(thread) => threads.push(thread),
            Err(error) => {
                drop(threads);
                self.report_failure(
                    er_new!(self.source(AktorAt::OnStop), error).er_at(self.caller),
                );
                self.run_callbacks();
            }
        }
    }

    pub fn run_callbacks(self: &Arc<Self>) {
        while let Some(callback) = self.stop.next_callback() {
            self.contain(AktorAt::OnStop, callback);
        }

        #[cfg(not(target_family = "wasm"))]
        self.callbacks_finished
            .raise(|payload| self.caught(payload));
    }

    pub async fn finish_callbacks(self: &Arc<Self>) {
        if !self.stop.is_stopping() {
            return;
        }

        #[cfg(not(target_family = "wasm"))]
        if !self.callbacks_finished.is_stopping() {
            wait_until(self.deadline(), self.callbacks_finished.stopped()).await;
        }
        #[cfg(target_family = "wasm")]
        self.run_callbacks();
    }

    pub(crate) fn source(&self, phase: AktorAt) -> AktorFailureSource<()> {
        AktorFailureSource::work(self.name.clone(), self.kind, phase)
    }

    pub(crate) fn contain(self: &Arc<Self>, phase: AktorAt, action: impl FnOnce()) {
        if let Err(panics) = caught(|| self.with_callback(action)) {
            self.report_failure(er_new!(self.source(phase), panics).er_at(self.caller));
        }
    }

    pub fn caught(&self, payload: Payload) {
        let source = self.source(AktorAt::Body);
        self.report_failure(er_new!(source, panic_report(payload)).er_at(self.caller));
    }

    pub(crate) fn report_failure(&self, failure: WorkFailure) {
        let hangs = failure.er_contains::<NotDone>();
        let owner = self.group();

        match owner {
            Some(owner) if self.should_stop_owner(owner.is_closing()) => {
                self.fail_owner(&owner, AktorFailureInput::from_tree(failure));
            }
            Some(owner) if hangs => {
                owner.fail(AktorFailureInput::from_tree(failure));
            }
            _ => self.forward_failure(&failure),
        }
    }

    fn forward_failure(&self, failure: &WorkFailure) {
        let report = self.failure_report((Verdict::of(failure), text(failure.er_snapshot())));
        self.report_to_app(report);
    }

    pub fn should_stop_owner(&self, owner_closes: bool) -> bool {
        match self.if_it_ends {
            AktorIfItEnds::OwnerGoesOn => false,
            AktorIfItEnds::OwnerCloses | AktorIfItEnds::OwnerFails => {
                owner_closes || !self.stop.is_stopping()
            }
        }
    }

    pub fn fail_owner(&self, owner: &crate::AktorKillSwitch, failure: AktorFailureInput) {
        owner.record_unstarted(&self.name, self.kind);
        owner.work_failed(failure);
    }

    #[cfg(not(target_family = "wasm"))]
    pub fn settled(self: &Arc<Self>) {
        self.settled.store(true, Ordering::Release);
        let Some(threads) = self.take_threads() else {
            return self.finish_join();
        };

        let work = self.clone();
        let joins = crate::group::start_reaper(move || {
            let mut threads = Some(threads);
            while let Some(running) = threads {
                for thread in running {
                    if let Err(payload) = thread.join() {
                        work.caught(payload);
                    }
                }
                threads = work.take_threads();
            }

            work.finish_join();
        });
        if let Err(error) = joins {
            self.retry_join.store(true, Ordering::Release);
            self.report_failure(er_new!(self.source(AktorAt::Drop), error).er_at(self.caller));

            // Only this thread can run the shutdown timer. Without a deadline we'd wait for ourselves.
            if self.deadline().is_some() {
                self.run_deferred_shutdowns();
            }
        }
    }
    #[cfg(target_family = "wasm")]
    pub fn settled(&self) {
        self.settled.store(true, Ordering::Release);
        self.joined.store(true, Ordering::Release);
        self.finish_join();
    }

    // Set `joined` under the same lock as `start_callbacks`. Later callbacks run without a join.
    #[cfg(not(target_family = "wasm"))]
    fn take_threads(&self) -> Option<Vec<std::thread::JoinHandle<()>>> {
        let mut threads = lock(&self.threads);
        if threads.is_empty() {
            self.joined.store(true, Ordering::Release);
            return None;
        }

        Some(core::mem::take(&mut *threads))
    }

    fn finish_join(&self) {
        #[cfg(aktor_dedicated)]
        if let Some(timing) = self.timing.get() {
            timing.finished.get_or_init(Instant::now);
        }
        self.finished.raise(|payload| self.caught(payload));
        if let Some(kill) = self.group() {
            kill.remove_work(self.id);
        }
        #[cfg(aktor_dedicated)]
        self.run_deferred_shutdowns();
    }

    #[cfg(aktor_dedicated)]
    fn run_deferred_shutdowns(&self) {
        for closing in self.take_deferred_shutdowns() {
            crate::executor::aktor_block_on(closing);
        }
    }

    pub fn running(&self) -> Option<crate::AktorRunning> {
        (!self.is_joined()).then(|| crate::AktorRunning {
            name: self.name.clone(),
            what: self.what(),
            line: Some(self.caller),
            at: self.at(),
            stopping: lock(&self.times).map(|times| times.requested_at),
            at_stop: Some(self.at_stop),
        })
    }

    fn what(&self) -> crate::AktorWhat {
        match self.kind {
            AktorExecution::StdThread
            | AktorExecution::TokioThread
            | AktorExecution::BrowserThread => crate::AktorWhat::Thread,
            _ => crate::AktorWhat::Task,
        }
    }

    fn at(&self) -> AktorAt {
        #[cfg(not(target_family = "wasm"))]
        if self.stop.is_stopping() && !self.callbacks_finished.is_stopping() {
            return AktorAt::OnStop;
        }

        let body = self.body.load(Ordering::Acquire);
        let running = body & (STARTED | RETURNED) == STARTED;
        if self.is_settled() {
            AktorAt::Drop
        } else if running && (body & ENDING == 0 || self.is_finished()) {
            AktorAt::Body
        } else if body & ENDING != 0 {
            AktorAt::End
        } else if body & RETURNED != 0 {
            AktorAt::Drop
        } else {
            AktorAt::Start
        }
    }

    pub fn failure_report(&self, (verdict, report): (Verdict, String)) -> FailureReport {
        let failure =
            crate::AktorFailure::new(self.name.clone(), self.what(), Some(self.caller), verdict);
        (failure, report)
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn report_owner(&self) -> Option<&WeakKill> {
        self.app.as_ref()
    }

    pub fn report_unread(self: &Arc<Self>, report: FailureReport) {
        #[cfg(aktor_browser_threads)]
        if let Some(worker) = self.worker_crash.get() {
            return worker.crash.unread(worker.app, self);
        }

        self.report_to_app(report);
    }

    pub fn report_to_app(&self, report: FailureReport) {
        match self.app.as_ref().and_then(WeakKill::upgrade) {
            Some(app) => app.report_failure(report),
            None => crate::group::failures::report_to_open_app(report, self.app_line),
        }
    }

    pub fn is_finished(&self) -> bool {
        self.finished.is_stopping()
    }

    pub fn is_joined(&self) -> bool {
        self.joined.load(Ordering::Acquire)
    }

    #[cfg(not(target_family = "wasm"))]
    async fn run_on_reaper(
        &self,
        run: EarlyEndCallback,
        wait: bool,
        fallback: bool,
    ) -> Option<bool> {
        let (send, result) = tokio::sync::oneshot::channel();
        let parked = Arc::new(lock::new(Some(run)));
        let task = parked.clone();
        let started = crate::group::start_reaper(move || {
            let run = lock(&task).take();
            if let Some(run) = run {
                let _ = send.send(run());
            }
        });
        if let Err(error) = started {
            self.report_failure(er_new!(self.source(AktorAt::End), error).er_at(self.caller));

            let callback = lock(&parked).take_if(|_| fallback);
            if let Some(run) = callback {
                return Some(run());
            }
        }

        if !wait {
            return None;
        }

        match result.await {
            Ok(ran) => Some(ran),
            Err(error) => {
                self.report_failure(er_new!(self.source(AktorAt::End), error).er_at(self.caller));
                None
            }
        }
    }

    pub fn not_done(&self) -> WorkFailure {
        er_new!(self.source(self.at()), NotDone::of(self)).er_at(self.caller)
    }

    pub fn end_early(self: &Arc<Self>, wait: bool) -> impl Future<Output = ()> + '_ {
        let settled = self.is_settled();
        let ending = self.ending().filter(|_| !settled);
        let failure = self.not_done();

        let early_end = match ending {
            Some(ending) => match ending.clone().prepare_early_end(failure) {
                Ok(run_end) => EarlyEnd::Run(run_end),
                Err(_) if wait => EarlyEnd::BodyReturned,
                Err(failure) => {
                    if self.mark_timeout() {
                        ending.report_end_failure(failure);
                    }
                    EarlyEnd::Nothing
                }
            },
            None => {
                if !wait && self.mark_timeout() {
                    self.report_failure(failure);
                }
                EarlyEnd::Nothing
            }
        };

        async move {
            match early_end {
                EarlyEnd::BodyReturned => return,
                EarlyEnd::Nothing => {}
                #[cfg(not(target_family = "wasm"))]
                EarlyEnd::Run(run_end) => match self.run_on_reaper(run_end, wait, true).await {
                    Some(false) => return,
                    None if self.leaves_body() && self.mark_timeout() => {
                        let failure = er_new!(self.source(AktorAt::End), NotDone::of(self));
                        self.report_failure(failure.er_at(self.caller));
                    }
                    Some(true) | None => {}
                },
                #[cfg(target_family = "wasm")]
                EarlyEnd::Run(run_end) => {
                    let mut ran = true;
                    self.contain(AktorAt::End, || ran = run_end());
                    if wait && !ran {
                        return;
                    }
                }
            }

            self.leave_worker();
            self.finished.raise(|payload| self.caught(payload));

            #[cfg(aktor_dedicated)]
            for closing in self.take_deferred_shutdowns() {
                let close = move || {
                    crate::executor::aktor_block_on(closing);
                    true
                };
                self.run_on_reaper(Box::new(close), wait, false).await;
            }
        }
    }

    fn ending(&self) -> Option<Arc<Ending>> {
        self.ending.get().and_then(Weak::upgrade)
    }

    #[cfg(not(aktor_dedicated))]
    pub fn leave_worker(&self) {
        #[cfg(aktor_browser_threads)]
        if self.has_run()
            && !self.is_settled()
            && let Some(app) = self.app.as_ref().and_then(WeakKill::upgrade)
        {
            app.abandon_host(self.id);
        }
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn trap_failure(&self, error: JsData) -> WorkFailure {
        let phase = if self.end_started() {
            AktorAt::End
        } else {
            AktorAt::Body
        };
        er_new!(self.source(phase), ThreadTrapped { error }).er_at(self.caller)
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn trapped(self: &Arc<Self>, error: JsData) {
        self.mark_returned();
        let failure = self.trap_failure(error);

        match self.ending() {
            _ if self.is_settled() => {
                self.forward_failure(&failure);
            }
            Some(ending) => ending.trapped(failure),
            None => self.report_failure(failure),
        }
        self.settled();
    }

    pub fn append_report(&self, text: &str) {
        let mut report = lock(&self.report);
        if !report.is_empty() {
            report.push('\n');
        }
        report.push_str(text);
    }

    pub fn report(&self) -> String {
        lock(&self.report).clone()
    }
}

impl Future for UntilCut {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;

        // Register before checking the deadline or we can miss a stop.
        ready!(this.work.stop.listen(&mut this.stopping, cx));
        let cutting = this.work.at_cut.listen(&mut this.cutting, cx);
        if cutting.is_ready() {
            return Poll::Ready(());
        }

        let Some(cut_at) = this.work.cut_at() else {
            return Poll::Pending;
        };
        if cut_at > Instant::now() {
            let timer = this.timer.get_or_insert_with(|| timer_at(cut_at));
            ready!(timer.as_mut().poll(cx));
        }

        // If the timer fires early, `is_cut()` would still say false on the last poll.
        this.work.cut();
        Poll::Ready(())
    }
}
impl Drop for UntilCut {
    fn drop(&mut self) {
        self.work.stop.forget(self.stopping);
        self.work.at_cut.forget(self.cutting);
    }
}

#[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
impl WokenAtStop {
    pub fn register(cx: &Context<'_>) -> Option<Self> {
        let work = Work::current().filter(|work| work.is_blocking_wait())?;
        let mut id = None;
        let _ = work.stop.listen(&mut id, cx);

        Some(Self { work, id })
    }

    pub fn is_stopping(&self) -> bool {
        self.work.stop.is_stopping()
    }
}
#[cfg(all(any(aktor_dedicated, aktor_browser_threads), panic = "unwind"))]
impl Drop for WokenAtStop {
    fn drop(&mut self) {
        self.work.stop.forget(self.id);
    }
}

fn in_actor() -> bool {
    #[cfg(feature = "local")]
    let local = crate::stopping::in_actor();
    #[cfg(not(feature = "local"))]
    let local = false;

    #[cfg(any(aktor_threads, feature = "bevy"))]
    let native = crate::owner_tasks::in_actor();
    #[cfg(not(any(aktor_threads, feature = "bevy")))]
    let native = false;

    local || native
}

impl Drop for Inside {
    fn drop(&mut self) {
        drop(swap(&CURRENT, self.outer.take()));
    }
}
#[cfg(aktor_dedicated)]
impl Drop for ThreadGuard {
    fn drop(&mut self) {
        drop(swap(&THREAD, self.0.take()));
    }
}
impl Drop for CallbackGuard {
    fn drop(&mut self) {
        drop(swap(&CALLBACK, self.0.take()));
    }
}

shows! {
    [] Work (work => name: work.name);
    [] UntilCut;
    [] Inside;
}
#[cfg(aktor_dedicated)]
shows! {
    [] ThreadGuard;
}
