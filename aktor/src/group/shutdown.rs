use super::*;
use crate::AktorFailureInput;
use crate::panic::{dispose_with, each, panic_tree};
use er::*;
use futures_util::FutureExt;
use std::panic::{AssertUnwindSafe, catch_unwind};

pub async fn published(
    mut result: watch::Receiver<Option<Arc<AktorShutdownReport>>>,
) -> AktorShutdownReport {
    loop {
        if let Some(report) = result.borrow_and_update().as_deref() {
            return report.clone();
        }
        if result.changed().await.is_err() {
            let mut report = crate::Recorder::new();
            report.publication_lost();
            return report.snapshot();
        }
    }
}

pub fn runner_report(kill: &AktorKillSwitch) -> AktorShutdownReport {
    kill.control.lock().snapshot()
}

/// Runners that missed their own deadline, whatever they published by now goes in the report.
fn unpublished_runners(kill: &AktorKillSwitch, runners: Vec<AktorKillSwitch>) {
    for runner in runners {
        let published = runner.control.completed.borrow().clone();
        let report = match published {
            Some(report) => (*report).clone(),
            None => {
                let mut report = runner_report(&runner);
                for actor in &mut report.actors {
                    if let Some(owner) = &mut actor.owner
                        && owner.retirement == crate::OwnerExit::StillRunning
                    {
                        owner.retirement = crate::OwnerExit::LeftRunning;
                    }
                }
                kill.fail(AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::GroupDriver,
                    "Runner did not publish its shutdown report"
                )));
                report
            }
        };
        unfinished_runners(kill, report);
    }
}

fn unfinished_runners(kill: &AktorKillSwitch, report: AktorShutdownReport) {
    kill.control.lock().report.actors.extend(
        report
            .actors
            .into_iter()
            .filter(|actor| actor.retirement().is_some_and(|exit| !exit.settled())),
    );
}

impl crate::OwnerExit {
    fn settled(self) -> bool {
        match self {
            Self::Released | Self::Terminated => true,
            Self::StillRunning | Self::LeftRunning | Self::EndNotStarted => false,
        }
    }
}

pub async fn finish(group: AktorGroup) -> AktorShutdownReport {
    let kill = group.killswitch();

    let backup = group.new_registration();
    let run = AssertUnwindSafe(group.collect()).catch_unwind().await;
    match run {
        Ok(report) => report,
        Err(payload) => {
            kill.driver_panicked(payload);
            {
                let mut state = kill.control.lock();
                if state.final_report.is_none() {
                    state.report.publication_lost();
                }
            }
            notify(&backup).await;
            backup.killswitch().wait_until_closed().await
        }
    }
}

impl AktorGroup {
    async fn collect(self) -> AktorShutdownReport {
        let kill = self.killswitch();
        kill.stop_with(StopCause::Requested);
        let grace = self.control.grace;
        let deadline = kill.deadline();

        #[cfg(not(target_family = "wasm"))]
        let mut entries = std::mem::take(
            &mut *self
                .actors
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
        );
        #[cfg(target_family = "wasm")]
        let mut entries = std::mem::take(&mut *self.actors.borrow_mut());

        let runners = core::mem::take(&mut kill.control.lock().runners);
        for runner in &runners {
            runner.stop_with(StopCause::Requested);
        }
        let mut unpublished = Vec::new();
        // A runner that ran past its deadline still has its `on_close` window, wait that out too.
        for runner in runners {
            match kill
                .bounded(
                    runner.callback_window_end(),
                    crate::group::shutdown::wait_rollback(&runner),
                )
                .await
            {
                Some(report) => unfinished_runners(&kill, report),
                None => unpublished.push(runner),
            }
        }

        let owners = u32::try_from(entries.len()).unwrap_or(u32::MAX);
        let deadline = deadline.min(shutdown_deadline(
            Instant::now(),
            crate::report::shutdown_budget(grace, owners),
        ));
        let cutoff = deadline
            .checked_sub(crate::report::reserve(grace))
            .unwrap_or(deadline);
        let mut current = None;

        while Instant::now() < cutoff.min(kill.deadline()) {
            let Some(mut entry) = entries.pop() else {
                break;
            };
            let id = entry.id;
            let until = shutdown_deadline(Instant::now(), grace).min(cutoff);
            let end_deadline = match entry.stuck {
                crate::AktorStuck::Kill => until,
                crate::AktorStuck::Leave => cutoff,
            };
            kill.control
                .lock()
                .owner_deadlines
                .insert(id, Some(end_deadline));
            kill.control.application_changed.send_replace(());
            if let Some(start) = entry.start.take() {
                contain(start, &kill, crate::AktorFailureSource::GroupDriver);
            }

            let mut unconfirmed = false;
            let result = {
                let mut outcome = core::pin::pin!(settled(&mut unconfirmed, entry.outcome.clone()));

                match kill.bounded(until, &mut outcome).await {
                    Some(result) => Some(result),
                    None => {
                        kill.control.lock().report.past_grace(id);
                        if until < cutoff
                            && entry.stuck == crate::AktorStuck::Kill
                            && entry.cut(&kill, until, cutoff)
                        {
                            kill.control
                                .lock()
                                .report
                                .set_exit(id, crate::OwnerExit::Terminated);
                            continue;
                        }

                        kill.bounded(cutoff, &mut outcome).await
                    }
                }
            };

            let Some(result) = result else {
                current = Some((entry, unconfirmed));
                break;
            };
            if let Some(actor) = kill.control.lock().report.actor_mut(id) {
                actor.owner_outcome(result);
            }
        }

        // A cut wakes the owner. Close every missed turn before any of them can run end.
        entries.retain(|entry| {
            let mut state = kill.control.lock();
            let waiting = state
                .report
                .actor_mut(entry.id)
                .and_then(|actor| actor.retirement())
                == Some(crate::OwnerExit::StillRunning);
            if waiting {
                state.owner_deadlines.insert(entry.id, None);
                state
                    .report
                    .set_exit(entry.id, crate::OwnerExit::EndNotStarted);
            }
            waiting
        });

        if !entries.is_empty() {
            kill.control.application_changed.send_replace(());
        }

        if let Some((entry, _)) = &mut current
            && entry.cut(&kill, cutoff, cutoff)
        {
            kill.control
                .lock()
                .report
                .set_exit(entry.id, crate::OwnerExit::Terminated);
            current = None;
        }

        for entry in entries.iter_mut().rev() {
            entry.cut(&kill, cutoff, cutoff);
        }

        // Leave time for woken owners to drop their futures before the report goes out.
        let mut left_running = false;
        if let Some((entry, mut unconfirmed)) = current {
            let id = entry.id;
            if let Some(result) = kill
                .bounded(deadline, settled(&mut unconfirmed, entry.outcome))
                .await
            {
                if let Some(actor) = kill.control.lock().report.actor_mut(id) {
                    actor.owner_outcome(result);
                }
            } else {
                left_running = true;
                if !unconfirmed {
                    kill.control
                        .lock()
                        .report
                        .set_exit(id, crate::OwnerExit::LeftRunning);
                }
            }
        }

        for entry in entries.into_iter().rev() {
            // A missed end still matters in the report after its owner drops.
            left_running |= match kill.bounded(deadline, entry.outcome).await {
                Some(Some(outcome)) => match outcome.retirement {
                    crate::OwnerExit::Released
                    | crate::OwnerExit::Terminated
                    | crate::OwnerExit::EndNotStarted => false,
                    crate::OwnerExit::StillRunning | crate::OwnerExit::LeftRunning => true,
                },
                Some(None) | None => true,
            };
        }

        if left_running {
            // With End the process waits out the hard deadline for whatever is still running.
            // The hard kill comes after `on_close` had its window.
            #[cfg(not(target_family = "wasm"))]
            if kill.control.process == crate::AktorProcess::End {
                kill.bounded(kill.hard_deadline(), core::future::pending::<()>())
                    .await;
                kill.control.lock().aborting = true;
            }
        }

        unpublished_runners(&kill, unpublished);
        kill.shorten_deadline();
        notify(&self).await;

        kill.wait_until_closed().await
    }
}

async fn settled(
    unconfirmed: &mut bool,
    outcome: impl Future<Output = Option<OwnerOutcome>>,
) -> OwnerOutcome {
    match outcome.await {
        Some(result) if result.retirement.settled() => result,
        _ => {
            // Losing the owner signal doesn't make it safe to close its database.
            *unconfirmed = true;
            core::future::pending().await
        }
    }
}

impl Entry {
    fn cut(&mut self, kill: &AktorKillSwitch, at: Instant, cutoff: Instant) -> bool {
        let source = crate::AktorFailureSource::GroupDriver;
        let last_cut = at >= cutoff;
        contain(|| (self.cancel)(last_cut), kill, source.clone());

        let mut terminated = false;
        if self.stuck == crate::AktorStuck::Kill
            && let Some(force) = self.give_up.take()
        {
            contain(|| terminated = force(), kill, source);
        }

        terminated
    }
}

pub async fn notify(group: &AktorGroup) {
    let kill = group.killswitch();
    kill.rollback_ready().await;
    #[cfg(not(target_family = "wasm"))]
    let observer = kill.control.lock().shutdown_hook.take();
    #[cfg(target_family = "wasm")]
    let observer = group.shutdown_hook.borrow_mut().take();

    super::observer::notify_observer(&kill, observer).await;
}

impl AktorKillSwitch {
    async fn rollback_ready(&self) {
        let mut changed = self.control.application_changed.subscribe();
        {
            let mut state = self.control.lock();
            if state.observer == Observer::Shutdown {
                return;
            }
            state.observer = Observer::RolledBack;
        }
        self.control.application_changed.send_replace(());
        #[cfg(not(target_family = "wasm"))]
        super::native::poke();

        while self.control.lock().observer == Observer::RolledBack {
            if changed.changed().await.is_err() {
                self.control.lock().report.publication_lost();
                break;
            }
        }
    }

    pub(super) fn driver_panicked(&self, payload: Box<dyn core::any::Any + Send>) {
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            panic_tree(&payload)
        )));
        drop_panic(payload, self, crate::AktorFailureSource::GroupDriver);
    }
}

#[cfg(not(target_family = "wasm"))]
pub fn timer(duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let wall_deadline = shutdown_deadline(Instant::now(), duration);

    // A runtime with timers disabled reports that by panicking. An aborting build uses the
    // independent timer without probing the runtime.
    #[cfg(all(feature = "tokio", panic = "unwind"))]
    if tokio::runtime::Handle::try_current().is_ok() {
        let deadline = shutdown_deadline(tokio::time::Instant::now().into_std(), duration);
        return Box::pin(async move {
            match catch_unwind(|| tokio::time::sleep_until(deadline.into())) {
                Ok(timer) => timer.await,
                Err(_) => crate::executor::sleep_until(wall_deadline).await,
            }
        });
    }

    Box::pin(crate::executor::sleep_until(wall_deadline))
}

pub async fn bounded<F: Future>(deadline: Instant, future: F) -> Option<F::Output> {
    #[cfg(not(target_family = "wasm"))]
    let timer = timer(deadline.saturating_duration_since(Instant::now()));
    #[cfg(target_family = "wasm")]
    let timer = sleep_until(deadline);

    tokio::pin!(timer, future);
    tokio::select! { biased; output = &mut future => Some(output), _ = &mut timer => None }
}

#[cfg(target_family = "wasm")]
pub async fn sleep_until(deadline: Instant) {
    browser_deadline(
        || deadline.saturating_duration_since(Instant::now()),
        gloo_timers::future::TimeoutFuture::new,
    )
    .await;
}

#[cfg(any(target_family = "wasm", all(test, feature = "tokio")))]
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
            let detail = panic_tree(payload).er_share();
            failures.push(source.clone().er_add(detail.clone()));
            let failure = AktorFailureInput::from_tree(er_new!(source.clone(), detail));
            kill.fail(failure);
        },
    );
    failures
}

/// `contain_drop` for a caught panic. Several panics travel as one `Failure`, they drop one at a
/// time so two panicking destructors can't abort.
pub(crate) fn drop_panic(
    payload: Box<dyn core::any::Any + Send>,
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
) {
    dispose_with(payload, |nested| {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            source.clone(),
            panic_tree(nested)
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
            panic_tree(payload)
        )));
    });
}

fn catch_panics(action: impl FnOnce(), mut record: impl FnMut(&Box<dyn core::any::Any + Send>)) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(action)) {
        each(payload, |payload, _| {
            record(&payload);
            dispose_with(payload, &mut record);
        });
    }
}

#[cfg(all(test, feature = "tokio", not(target_family = "wasm")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn browser_deadlines() -> ErTest {
        use std::cell::Cell;

        let max = i32::MAX as u64;

        for duration in [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_millis(max),
            Duration::from_millis(max + 1),
            Duration::from_millis(2 * max + 17),
        ] {
            let remaining = Cell::new(duration);
            let mut elapsed = Duration::ZERO;

            browser_deadline(
                || remaining.get(),
                |chunk| {
                    assert!(i32::try_from(chunk).is_ok());

                    let wait = Duration::from_millis(u64::from(chunk));

                    remaining.set(remaining.get().saturating_sub(wait));
                    elapsed += wait;
                    core::future::ready(())
                },
            )
            .await;
            assert!(remaining.get().is_zero());
            assert!(
                elapsed >= duration && elapsed.saturating_sub(duration) < Duration::from_millis(1)
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn lost_report_channel() -> ErTest {
        let (sender, result) = watch::channel(None);
        drop(sender);

        let report = tokio::time::timeout(Duration::from_secs(1), published(result)).await?;
        assert!(
            report
                .into_result()
                .unwrap_err()
                .1
                .contains(crate::report::LOST_REPORT)
        );
        Ok(())
    }

    #[tokio::test]
    async fn lost_owner_holds_dependency() -> ErTest {
        let mut group = AktorGroup::with_grace(Duration::from_millis(10));
        group.start().er_test()?;
        let completed = group.killswitch().wait_until_closed();
        let (close, mut database) = tokio::sync::oneshot::channel();

        group.track_member();
        group
            .register_owner(
                crate::group::shutdown::OwnerRegistration {
                    name: "database".into(),
                    kind: crate::AktorExecution::TokioThread,
                    stuck: crate::AktorStuck::Leave,
                },
                Box::new(move || close.send(()).unwrap()),
                Box::new(|_| {}),
                None,
                Box::pin(core::future::pending()),
            )
            .er_test()?;

        group.track_member();
        group
            .register_owner(
                crate::group::shutdown::OwnerRegistration {
                    name: "lost writer".into(),
                    kind: crate::AktorExecution::TokioThread,
                    stuck: crate::AktorStuck::Leave,
                },
                Box::new(|| {}),
                Box::new(|_| {}),
                None,
                Box::pin(async {
                    OwnerOutcome {
                        retirement: crate::OwnerExit::StillRunning,
                        init: crate::InitState::Ready,
                        ran_past_grace: false,
                    }
                }),
            )
            .er_test()?;

        group.killswitch().stop_with(StopCause::Requested);
        let report = tokio::time::timeout(Duration::from_secs(1), completed).await?;
        assert!(
            report
                .to_string()
                .contains("Cleanup could not be confirmed for lost writer")
        );
        assert!(database.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn stop_keeps_one_deadline() -> ErTest {
        let mut group = AktorGroup::with_grace(Duration::from_secs(5));
        group.start().er_test()?;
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
        assert_eq!(kill.deadline(), deadlines[0]);
        assert!(!kill.wait_until_closed().await.failed());

        Ok(())
    }
}

pub struct OwnerRegistration {
    pub name: String,
    pub kind: crate::AktorExecution,
    pub stuck: crate::AktorStuck,
}

pub fn wait_rollback(
    kill: &AktorKillSwitch,
) -> impl Future<Output = AktorShutdownReport> + Send + 'static + use<> {
    let kill = kill.clone();
    async move {
        let mut changed = kill.control.application_changed.subscribe();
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
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    pub(crate) async fn cleanup_turn(
        &self,
        force: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Option<Instant> {
        loop {
            let forced = *force.borrow_and_update();
            {
                let state = self.control.lock();
                if let Some(deadline) = state.owner_deadlines.get(&self.actor_id()) {
                    return *deadline;
                }
                if state.finished || forced {
                    return None;
                }
            }

            force.changed().await.ok()?;
        }
    }

    #[cfg(all(feature = "wasm_browser_workers", target_family = "wasm"))]
    pub(crate) fn granted_end_deadline(&self) -> Option<Instant> {
        let state = self.control.lock();
        if state.finished {
            return None;
        }
        state
            .owner_deadlines
            .get(&self.actor_id())
            .copied()
            .flatten()
    }

    #[cfg(any(
        all(
            feature = "local",
            any(feature = "tokio", feature = "bevy"),
            not(target_family = "wasm")
        ),
        aktor_browser_local,
        all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        ),
    ))]
    pub(crate) async fn local_cleanup_turn(&self) -> Option<Instant> {
        let mut changed = self.control.application_changed.subscribe();
        let mut completed = self.control.completed.subscribe();
        loop {
            if completed.borrow_and_update().is_some() {
                return None;
            }
            {
                let state = self.control.lock();
                if state.finished {
                    return None;
                }
                if let Some(until) = state.owner_deadlines.get(&self.actor_id()) {
                    return *until;
                }
            }

            tokio::select! {
                result = changed.changed() => result.ok()?,
                _ = completed.changed() => return None,
            }
        }
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    feature = "bevy",
    aktor_browser_local
))]
pub async fn end_within<F: Future>(
    until: Instant,
    stuck: crate::AktorStuck,
    end: F,
) -> Option<F::Output> {
    if Instant::now() >= until {
        return None;
    }
    match stuck {
        crate::AktorStuck::Kill => bounded(until, end).await,
        crate::AktorStuck::Leave => Some(end.await),
    }
}
