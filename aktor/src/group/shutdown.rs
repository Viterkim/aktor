use super::*;
#[cfg(not(target_family = "wasm"))]
use crate::AktorProcess;
use crate::lock::lock;
use crate::panic::{Caught, catch, dispose_with, each, panics_in};
use crate::{AktorFailureInput, OwnerExit};
use core::{future::poll_fn, pin::pin, task::Poll};
use er::*;
use futures_util::FutureExt;

pub async fn published<All: watch::Has<Option<Arc<CloseRecord>>>>(
    mut result: watch::Receiver<Option<Arc<CloseRecord>>, All>,
) -> CloseRecord {
    loop {
        if let Some(report) = result.borrow_and_update().as_deref() {
            return report.clone();
        }
        if result.changed().await.is_err() {
            let mut report = crate::Recorder::default();
            report.publication_lost();
            return report.snapshot();
        }
    }
}

#[derive(Er)]
struct RunnerReportMissing {
    waiting_for: Vec<String>,
}

fn collect_runner(kill: &AktorKillSwitch, id: crate::ActorId, report: CloseRecord) {
    let runner = {
        let mut state = kill.control.lock();
        state.report.actors.extend(report.actors);
        state.report.hanging.extend(report.hanging);
        state.report.failures.extend(report.failures);

        let runner = state.runners.remove(&id);
        if let Some(runner) = &runner {
            let started = runner.control.lock().report.started_at.clone();
            state.report.started_at.extend(started);
        }
        runner
    };
    drop(runner);
}

pub async fn finish(group: &AktorGroup) {
    if let Err(payload) = Caught::new(group.collect()).await {
        group.killswitch().driver_panicked(payload);

        {
            let mut state = group.control.lock();
            if state.final_report.is_none() {
                state.report.publication_lost();
            }
        }

        notify(group).await;
    }
}

impl AktorGroup {
    async fn collect(&self) {
        let kill = self.killswitch();
        let runners = self.control.lock().runners.clone();
        for runner in runners.values() {
            runner.stop_by(&kill, StopCause::Requested);
        }
        #[cfg(aktor_works)]
        kill.request_work_stop();
        for entry in lock(&self.actors).clone() {
            contain(
                || entry.owned.quitting(),
                &kill,
                crate::AktorFailureSource::GroupDriver,
            );
        }

        let close = self.close_in_order(&kill, &runners);
        if wait_until(kill.deadline(), close).await != Some(true) {
            self.cut(&kill).await;
        }

        notify(self).await;
    }

    async fn close_in_order(&self, kill: &AktorKillSwitch, runners: &Runners) -> bool {
        #[cfg(aktor_works)]
        futures_util::future::join(kill.wait_for_start(), kill.wait_for_work()).await;

        for (&id, runner) in runners {
            let report = wait_rollback(runner).await;
            if !runner.is_closed() {
                runner.release_unclaimed_start();
                runner.wait_until_closed().await;
            }
            collect_runner(kill, id, runner.incomplete_shutdown(report));
        }

        loop {
            let Some(entry) = lock(&self.actors).last().cloned() else {
                break;
            };

            #[cfg(aktor_works)]
            kill.wait_for_work().await;

            if kill.deadline().is_some_and(|at| Instant::now() >= at) {
                return false;
            }
            entry.close(kill);
            if !entry.settled().await {
                kill.control.lock().owner_report_lost = true;
            }

            drop(lock(&self.actors).pop());
        }

        #[cfg(aktor_works)]
        {
            kill.wait_for_work().await;
            kill.wait_for_start().await;
            kill.wait_for_work().await;
            kill.close_work_registration();
            kill.wait_for_work().await;
            #[cfg(aktor_dedicated)]
            {
                kill.close_workers();
                kill.wait_for_workers().await;
            }
        }

        true
    }

    async fn cut(&self, kill: &AktorKillSwitch) {
        #[cfg(aktor_works)]
        {
            if kill.start_running() {
                kill.report_stuck_start();
                #[cfg(not(target_family = "wasm"))]
                self.arm_exit_watchdog(kill);
            }
            kill.cut_work().await;
        }

        let runners = kill.control.lock().runners.clone();
        for (id, runner) in runners {
            let report = wait_rollback(&runner)
                .now_or_never()
                .unwrap_or_else(|| runner.missing_report(kill));
            runner.release_unclaimed_start();
            collect_runner(kill, id, runner.incomplete_shutdown(report));
        }

        let entries = lock(&self.actors).clone();
        let mut unfinished = Vec::new();
        for entry in entries.iter().rev() {
            if entry.settled().now_or_never() != Some(true) {
                unfinished.push((entry, entry.cut(kill)));
            }
        }

        let deadline = Instant::now() + crate::report::FINAL_GRACE;
        for (entry, _) in &unfinished {
            if let Some(failure) = entry.owned.missing_cut_report()
                && bounded(deadline, entry.settled()).await.is_none()
            {
                let actor = AktorKillSwitch {
                    control: kill.control.clone(),
                    member: Member::new(entry.id),
                };
                actor.fail(failure);
            }
        }

        let deadline = Instant::now() + crate::report::JOBS_DROP;
        for (entry, _) in &unfinished {
            if let Some(gone) = entry.owned.jobs_gone()
                && bounded(deadline, gone).await.is_none()
            {
                entry.owned.leave_jobs();
            }
        }

        for (entry, terminated) in unfinished {
            let mut state = kill.control.lock();
            let (closing, ending) = (state.closing_actor, state.ending);
            if let Some(actor) = state.report.actor_mut(entry.id) {
                actor.stopping.get_or_insert_with(|| kill.stop_time());
                actor.timed_out(closing, ending, terminated);
            }

            #[cfg(not(target_family = "wasm"))]
            if !terminated && self.control.process() == AktorProcess::Exit {
                state.aborting = true;
            }
        }
        lock(&self.actors).clear();

        if !kill.control.lock().snapshot().failed() {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                "shutdown exceeded its deadline"
            )));
        }
    }

    #[cfg(all(aktor_works, not(target_family = "wasm")))]
    fn arm_exit_watchdog(&self, kill: &AktorKillSwitch) {
        match self.process {
            AktorProcess::Exit => {}
            AktorProcess::KeepRunning => return,
        }

        self.control.process.get_or_init(|| self.process);
        self.control.lock().observer = Observer::Shutdown;
        super::native::watchdog(kill);
    }
}

impl crate::AktorOutcome {
    fn timed_out(
        &mut self,
        closing: Option<crate::ActorId>,
        ending: Option<crate::ActorId>,
        terminated: bool,
    ) {
        let Some(owner) = &mut self.owner else {
            return;
        };

        owner.ran_past_grace = closing == Some(self.id);
        let missed_end = self.init.has_end() && ending != Some(self.id);
        owner.retirement = match (terminated, missed_end) {
            (true, true) => OwnerExit::EndNotStarted,
            (true, false) => OwnerExit::Terminated,
            (false, true) => OwnerExit::LeftRunningBeforeEnd,
            (false, false) => OwnerExit::LeftRunning,
        };
    }
}

impl Entry {
    fn cut(&self, kill: &AktorKillSwitch) -> bool {
        let mut terminated = false;
        contain(
            || terminated = self.owned.cut(),
            kill,
            crate::AktorFailureSource::GroupDriver,
        );
        terminated
    }

    fn close(&self, kill: &AktorKillSwitch) {
        let mut state = kill.control.lock();
        if state.closing_actor == Some(self.id) {
            return;
        }

        state.closing_actor = Some(self.id);
        if let Some(actor) = state.report.actor_mut(self.id) {
            actor.stopping.get_or_insert_with(|| kill.stop_time());
        }
        drop(state);

        kill.wake_waiting();
        contain(
            || self.owned.close(),
            kill,
            crate::AktorFailureSource::GroupDriver,
        );
    }

    async fn settled(&self) -> bool {
        poll_fn(|cx| {
            let outcome = core::mem::replace(&mut *lock(&self.outcome), Outcome::Polling);
            let (outcome, polled) = match outcome {
                Outcome::Waiting(mut future) => match future.as_mut().poll(cx) {
                    Poll::Ready(ended) => (Outcome::Ended(ended), Poll::Ready(ended)),
                    Poll::Pending => (Outcome::Waiting(future), Poll::Pending),
                },
                Outcome::Ended(ended) => (Outcome::Ended(ended), Poll::Ready(ended)),
                Outcome::Polling => (Outcome::Ended(None), Poll::Ready(None)),
            };

            *lock(&self.outcome) = outcome;
            polled
        })
        .await
        .is_some_and(|end| end.retirement.settled())
    }
}

pub async fn notify(group: &AktorGroup) {
    let kill = group.killswitch();
    #[cfg(aktor_dedicated)]
    if kill.control.lock().rollback_without_listener() {
        kill.wake_waiting();
        return;
    }

    if kill.control.lock().run_polls.unwrap_or_default() > 0 {
        let mut changed = kill.control.changes();
        let finished = async {
            while kill.control.lock().run_polls.unwrap_or_default() > 0 {
                if changed.changed().await.is_err() {
                    break;
                }
            }
        };
        if wait_until(kill.deadline(), finished).await.is_none() {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                "a poll of `run` exceeded the shutdown deadline"
            )));
        }
    }

    kill.rollback_ready().await;
    let observer = kill.control.lock().shutdown_hook.take();

    super::observer::notify_observer(kill, observer).await;
}

#[derive(Debug)]
pub struct RunPoll<'a>(&'a AktorKillSwitch);
impl Drop for RunPoll<'_> {
    fn drop(&mut self) {
        let mut state = self.0.control.lock();
        if let Some(polls) = &mut state.run_polls {
            *polls -= 1;
            if *polls == 0 && state.stopping() {
                drop(state);
                self.0.wake_waiting();
            }
        }
    }
}

impl AktorKillSwitch {
    pub fn polling_run(&self) -> Option<RunPoll<'_>> {
        let mut state = self.control.lock();
        if state.stopping() {
            return None;
        }
        *state.run_polls.as_mut()? += 1;
        Some(RunPoll(self))
    }

    fn release_unclaimed_start(&self) {
        let mut state = self.control.lock();
        if state.observer == Observer::Shutdown || state.shutdown_hook.is_none() {
            return;
        }
        state.observer = Observer::Shutdown;
        let has_caller = state.joins_owner();
        drop(state);

        if !has_caller {
            self.runner_dropped();
        }
        self.resume_shutdown();
    }

    fn missing_report(&self, app: &Self) -> CloseRecord {
        let report = self.unfinished_report();

        let waiting_for = self.running_now().iter().map(ToString::to_string).collect();
        app.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            RunnerReportMissing { waiting_for }
        )));
        report
    }

    fn unfinished_report(&self) -> CloseRecord {
        let mut state = self.control.lock();
        let mut report = state.snapshot();
        let (closing, ending) = (state.closing_actor, state.ending);
        #[cfg(aktor_works)]
        for work in state.works.values().filter(|work| work.hangs()) {
            let recorded = report
                .failures
                .iter()
                .any(|failure| failure.is_overdue_work() && failure.name() == Some(&work.name));
            if !recorded {
                let failure = AktorFailureInput::from_tree(work.not_done());
                report
                    .failures
                    .push(state.report.failure_record(work.id, failure));
            }
        }
        let starting = state.runners.clone();
        drop(state);

        for actor in &mut report.actors {
            if actor.retirement() != Some(OwnerExit::StillRunning) {
                continue;
            }

            #[cfg(aktor_browser_workers)]
            let terminated = actor.kind == crate::AktorExecution::BrowserWebWorker
                && self.control.actors.upgrade().is_some_and(|entries| {
                    let entry = lock(&entries)
                        .iter()
                        .find(|entry| entry.id == actor.id)
                        .cloned();
                    entry.is_some_and(|entry| entry.cut(self))
                });
            #[cfg(not(aktor_browser_workers))]
            let terminated = false;
            actor.timed_out(closing, ending, terminated);
        }

        for actor in starting.values() {
            let unfinished = actor.unfinished_report();
            report.actors.extend(unfinished.actors);
            report.failures.extend(unfinished.failures);
            report.hanging.extend(unfinished.hanging);
        }
        report
    }

    pub fn wake_waiting(&self) {
        self.control
            .signals
            .changed
            .send_catching((), |payload| self.driver_panicked(payload));
    }

    async fn rollback_ready(&self) {
        {
            let mut state = self.control.lock();
            if state.observer == Observer::Shutdown {
                return;
            }
            state.observer = Observer::RolledBack;
        }
        self.wake_waiting();

        let mut changed = self.control.changes();
        while self.control.lock().observer != Observer::Shutdown {
            if changed.changed().await.is_err() {
                self.control.lock().report.publication_lost();
                break;
            }
        }
    }

    pub fn driver_panicked(&self, payload: Box<dyn core::any::Any + Send>) {
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            panics_in(&payload)
        )));
        drop_panic(payload, self, crate::AktorFailureSource::GroupDriver);
    }
}

pub const MAX_DELAY: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

#[cfg(not(target_family = "wasm"))]
pub fn timer(duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let wall_deadline = shutdown_deadline(Instant::now(), duration);

    timer_on(
        wall_deadline,
        #[cfg(all(aktor_tokio, panic = "unwind"))]
        shutdown_deadline(tokio::time::Instant::now().into_std(), duration),
    )
}

#[cfg(aktor_tokio)]
pub fn timer_at_instant(at: Instant) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    timer_on(
        at,
        #[cfg(all(aktor_tokio, panic = "unwind"))]
        at,
    )
}

#[cfg(not(target_family = "wasm"))]
fn timer_on(
    wall_deadline: Instant,
    #[cfg(all(aktor_tokio, panic = "unwind"))] tokio_deadline: Instant,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    // Tokio panics when its timers are off, and we can only catch that with unwinding.
    #[cfg(all(aktor_tokio, panic = "unwind"))]
    if tokio::runtime::Handle::try_current().is_ok() {
        let tokio = async move {
            match catch(|| tokio::time::sleep_until(tokio_deadline.into())) {
                Ok(timer) => timer.await,
                Err(_) => crate::executor::sleep_until(wall_deadline).await,
            }
        };
        return Box::pin(crate::executor::sleep_or(wall_deadline, tokio));
    }

    Box::pin(crate::executor::sleep_until(wall_deadline))
}

#[cfg(all(aktor_works, not(target_family = "wasm")))]
pub type Timer = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(all(aktor_works, target_family = "wasm"))]
pub type Timer = Pin<Box<dyn Future<Output = ()>>>;

#[cfg(aktor_works)]
pub fn timer_at(deadline: Instant) -> Timer {
    #[cfg(not(target_family = "wasm"))]
    {
        timer_on(
            deadline,
            #[cfg(all(aktor_tokio, panic = "unwind"))]
            shutdown_deadline(
                tokio::time::Instant::now().into_std(),
                deadline.saturating_duration_since(Instant::now()),
            ),
        )
    }

    #[cfg(target_family = "wasm")]
    Box::pin(sleep_until(deadline))
}

pub async fn wait_until<F: Future>(deadline: Option<Instant>, future: F) -> Option<F::Output> {
    match deadline {
        Some(deadline) => bounded(deadline, future).await,
        None => Some(future.await),
    }
}

pub async fn bounded<F: Future>(deadline: Instant, future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    #[cfg(not(target_family = "wasm"))]
    let mut timer = timer_at(deadline);
    #[cfg(target_family = "wasm")]
    let mut timer = pin!(sleep_until(deadline));

    poll_fn(|cx| {
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }

        if Instant::now() >= deadline {
            return Poll::Ready(None);
        }
        timer.as_mut().poll(cx).map(|()| None)
    })
    .await
}

#[cfg(target_family = "wasm")]
pub async fn sleep_until(deadline: Instant) {
    browser_deadline(
        || deadline.saturating_duration_since(Instant::now()),
        gloo_timers::future::TimeoutFuture::new,
    )
    .await;
}

#[cfg(target_family = "wasm")]
async fn browser_deadline<F: Future<Output = ()>>(
    mut remaining: impl FnMut() -> Duration,
    mut schedule: impl FnMut(u32) -> F,
) {
    loop {
        let duration = remaining();

        if duration.is_zero() {
            return;
        }

        schedule(crate::timeout::browser_millis(duration)).await;
    }
}

pub(crate) fn contain_drop(
    value: impl Sized,
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
) -> Vec<ErTree<crate::AktorFailureSource<()>>> {
    let mut failures = Vec::new();
    catch_panics(
        || drop(value),
        |payload| {
            let detail = panics_in(payload);
            failures.push(source.clone().er_add(detail.clone()));
            let failure = AktorFailureInput::from_tree(er_new!(source.clone(), detail));
            kill.fail(failure);
        },
    );
    failures
}

pub(crate) fn drop_panic(
    payload: Box<dyn core::any::Any + Send>,
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
) {
    dispose_with(payload, |nested| {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            source.clone(),
            panics_in(nested)
        )));
    });
}

pub(crate) fn contain(
    action: impl FnOnce(),
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
) {
    contain_with(action, kill, || source.clone());
}

pub(crate) fn contain_with(
    action: impl FnOnce(),
    kill: &AktorKillSwitch,
    source: impl Fn() -> crate::AktorFailureSource<()>,
) {
    catch_panics(action, |payload| {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            source(),
            panics_in(payload)
        )));
    });
}

pub fn catch_panics(
    action: impl FnOnce(),
    mut record: impl FnMut(&Box<dyn core::any::Any + Send>),
) {
    #[cold]
    fn caught(
        payload: Box<dyn core::any::Any + Send>,
        record: &mut dyn FnMut(&Box<dyn core::any::Any + Send>),
    ) {
        each(payload, |payload, _| {
            record(&payload);
            dispose_with(payload, &mut *record);
        });
    }

    if let Err(payload) = catch(action) {
        caught(payload, &mut record);
    }
}

#[cfg(all(test, aktor_tokio))]
mod tests {
    use super::*;

    struct Closes<F>(Mutex<Option<F>>);
    impl<F: FnOnce() + Send> Owned for Closes<F> {
        fn close(&self) {
            if let Some(close) = lock(&self.0).take() {
                close();
            }
        }

        fn cut(&self) -> bool {
            false
        }
    }
    fn closes(close: impl FnOnce() + Send + 'static) -> Box<dyn Owned> {
        Box::new(Closes(Mutex::new(Some(close))))
    }

    #[tokio::test]
    async fn lost_report_channel() -> ErTest {
        let (sender, result) = watch::channel(None);
        drop(sender);

        let report = tokio::time::timeout(Duration::from_secs(1), published(result)).await?;
        let report = report.into_closed().unwrap_err().1;
        assert!(report.contains(crate::report::LOST_REPORT));
        Ok(())
    }

    #[tokio::test]
    async fn workers_missed_cleanup() -> ErTest {
        let mut group = AktorGroup::with_grace(Duration::ZERO);
        group.start(crate::owner::ThreadBackend::Tokio).er_test()?;

        for name in ["earlier", "later"] {
            group.track_member();
            group
                .register_owner(
                    OwnerRegistration {
                        name: name.into(),
                        kind: crate::AktorExecution::BrowserWebWorker,
                    },
                    closes(|| {}),
                    core::future::pending(),
                )
                .er_test()?;
        }

        let kill = group.killswitch();
        kill.stop_with(StopCause::Requested);
        let report = kill.wait_until_closed().await.to_string();
        assert!(
            report.contains("before `end` started for earlier, later"),
            "{report}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn released_owner_is_omitted() -> ErTest {
        let mut group = AktorGroup::with_grace(Duration::ZERO);
        group.start(crate::owner::ThreadBackend::Tokio).er_test()?;

        let released = core::future::ready(OwnerOutcome {
            retirement: OwnerExit::Released,
            init: crate::InitState::Ready,
            ran_past_grace: false,
        });
        let owners: [(&str, Box<dyn Owned>, CloseFuture); 2] = [
            ("music", closes(|| {}), Box::pin(released)),
            ("stuck", closes(|| {}), Box::pin(core::future::pending())),
        ];
        for (name, end, outcome) in owners {
            group.track_member();
            group
                .register_owner(
                    OwnerRegistration {
                        name: name.into(),
                        kind: crate::AktorExecution::TokioTask,
                    },
                    end,
                    outcome,
                )
                .er_test()?;
        }

        let kill = group.killswitch();
        kill.stop_with(StopCause::Requested);
        let report = kill.wait_until_closed().await.to_string();
        assert!(!report.contains("music"), "{report}");
        Ok(())
    }

    #[tokio::test]
    async fn end_after_a_broken_waker() -> ErTest {
        use std::task::{Context, Wake};

        struct Broken;
        impl Wake for Broken {
            fn wake(self: Arc<Self>) {
                panic!("waker failed");
            }
        }

        let mut group = AktorGroup::with_grace(Duration::from_secs(1));
        group.start(crate::owner::ThreadBackend::Tokio).er_test()?;

        let (end, mut ended) = tokio::sync::oneshot::channel();
        group.track_member();
        group
            .register_owner(
                OwnerRegistration {
                    name: "actor".into(),
                    kind: crate::AktorExecution::TokioTask,
                },
                closes(move || end.send(()).unwrap()),
                core::future::ready(OwnerOutcome {
                    retirement: crate::OwnerExit::Released,
                    init: crate::InitState::Ready,
                    ran_past_grace: false,
                }),
            )
            .er_test()?;

        let kill = group.killswitch();
        let mut changed = kill.control.changes();
        let mut waiting = pin!(changed.changed());
        let waker = Arc::new(Broken).into();
        let _ = waiting.as_mut().poll(&mut Context::from_waker(&waker));

        kill.stop_with(StopCause::Requested);
        kill.wait_until_closed().await;
        ended.try_recv()?;
        Ok(())
    }

    #[tokio::test]
    async fn stop_keeps_one_deadline() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(5));
        let kill = group.killswitch();
        let racers: Vec<_> = (0..8)
            .map(|_| {
                let kill = kill.clone();

                std::thread::spawn(move || {
                    kill.stop_with(StopCause::Requested);
                    kill.deadline()
                })
            })
            .collect();

        let deadlines: Vec<_> = racers
            .into_iter()
            .map(|racer| racer.join().unwrap())
            .collect();

        assert!(deadlines.iter().all(|value| *value == deadlines[0]));
        kill.wait_until_closed().await;

        Ok(())
    }
}

#[cfg(target_family = "wasm")]
pub fn on_this_thread(outcome: impl Future<Output = OwnerOutcome> + 'static) -> CloseFuture {
    let kept = crate::kept::Kept::new(Box::pin(outcome));

    Box::pin(poll_fn(move |cx| {
        let polled = kept.with(|outcome| outcome.as_mut().poll(cx));
        polled.unwrap_or(Poll::Ready(OwnerOutcome {
            retirement: crate::OwnerExit::Terminated,
            init: crate::InitState::Unknown,
            ran_past_grace: false,
        }))
    }))
}

pub struct OwnerRegistration {
    pub name: String,
    pub kind: crate::AktorExecution,
}

pub fn wait_rollback(
    kill: &AktorKillSwitch,
) -> impl Future<Output = CloseRecord> + Send + 'static + use<> {
    let kill = kill.clone();
    async move {
        let mut changed = kill.control.changes();
        let closed = kill.wait_until_closed();
        tokio::pin!(closed);

        loop {
            {
                let mut state = kill.control.lock();
                if state.observer == Observer::RolledBack {
                    return state.snapshot();
                }
            }
            tokio::select! {
                report = &mut closed => return report,
                signal = changed.changed() => if signal.is_err() {
                    kill.control.lock().report.publication_lost();
                    return kill.control.lock().report.snapshot();
                },
            }
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "bevy"))]
impl AktorKillSwitch {
    fn take_turn(&self) -> Poll<bool> {
        let now = Instant::now();
        let mut state = self.control.lock();
        if state.finished || state.deadline.is_some_and(|at| now >= at) {
            return Poll::Ready(false);
        }
        if state.closing_actor != Some(self.actor_id()) {
            return Poll::Pending;
        }

        state.ending = state.closing_actor;
        Poll::Ready(true)
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn can_end(&self) -> bool {
        let state = self.control.lock();
        state.finished || state.closing_actor == Some(self.actor_id())
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub async fn cleanup_turn(&self, force: &mut watch::Receiver<bool>) -> bool {
        while !*force.borrow_and_update() {
            if let Poll::Ready(turn) = self.take_turn() {
                return turn;
            }
            if force.changed().await.is_err() {
                break;
            }
        }
        false
    }

    #[cfg(aktor_browser_workers)]
    pub(crate) fn granted_end_deadline(&self) -> Option<Option<Instant>> {
        match self.take_turn() {
            Poll::Ready(true) => Some(self.deadline()),
            Poll::Ready(false) | Poll::Pending => None,
        }
    }

    #[cfg(any(
        all(feature = "local", aktor_task, not(target_family = "wasm")),
        aktor_browser_local,
    ))]
    pub async fn local_cleanup_turn(&self) -> bool {
        let mut changed = self.control.changes();
        let mut completed = self.control.completes();
        loop {
            if completed.borrow_and_update().is_some() {
                return false;
            }
            if let Poll::Ready(turn) = self.take_turn() {
                return turn;
            }

            tokio::select! {
                result = changed.changed() => if result.is_err() { return false; },
                _ = completed.changed() => return false,
            }
        }
    }
}
