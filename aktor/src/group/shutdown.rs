use super::*;
#[cfg(not(target_family = "wasm"))]
use crate::AktorProcess;
use crate::group::turns::{Asks, Turns};
use crate::lock::lock;
use crate::panic::{Caught, catch, dispose_with, each, panics_in};
use crate::{AktorFailureInput, AktorStuck, Cut};
use core::{
    future::poll_fn,
    pin::pin,
    task::{Poll, ready},
};
use er::*;
use futures_util::future::{Either, select};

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
    actors: Vec<String>,
}
async fn unpublished_runners(
    kill: &AktorKillSwitch,
    runners: &mut Runners,
    unpublished: Vec<crate::ActorId>,
    until: Instant,
) {
    for id in unpublished {
        let runner = runners[&id].clone();
        let report = match bounded(until, wait_rollback(&runner)).await {
            Some(report) => report,
            None => {
                runners.remove(&id);
                runner.tell_untaken_start();
                let mut state = runner.control.lock();
                let mut report = state.snapshot();
                for actor in &mut report.actors {
                    if let Some(owner) = &mut actor.owner
                        && owner.retirement == crate::OwnerExit::StillRunning
                    {
                        owner.retirement = crate::OwnerExit::LeftRunning;
                    }
                }
                drop(state);
                kill.fail(AktorFailureInput::from_tree(er_new!(
                    crate::AktorFailureSource::GroupDriver,
                    RunnerReportMissing {
                        actors: report
                            .actors
                            .iter()
                            .map(|actor| actor.name.clone())
                            .collect(),
                    }
                )));
                report
            }
        };
        unfinished_runner(kill, id, runner.left_behind(report));
    }
}

// Report and list change under the same lock. When our thread traps, the page asks every runner that's still on the
// list.
fn unfinished_runner(kill: &AktorKillSwitch, id: crate::ActorId, report: CloseRecord) {
    let runner = {
        let mut state = kill.control.lock();
        state.report.actors.extend(report.actors);
        state.report.hanging.extend(report.hanging);
        state.report.failures.extend(report.failures);
        state.runners.remove(&id)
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

struct GivesBack {
    turns: Option<Arc<Turns>>,
    before: Duration,
    lost: Duration,
    looked: Instant,
    grace: Duration,
}
impl GivesBack {
    fn new(turns: Option<Arc<Turns>>, grace: Duration) -> Self {
        let now = Instant::now();
        if let Some(turns) = &turns
            && let Some(poke) = turns.ask(Asks::Closing, now)
        {
            poke.wake();
        }

        Self {
            before: turns
                .as_ref()
                .map_or(Duration::ZERO, |turns| turns.lost(now)),
            turns,
            lost: Duration::ZERO,
            looked: now,
            grace,
        }
    }

    fn step(&self) -> Duration {
        (self.grace / 64).max(Duration::from_millis(1))
    }

    fn starts_over(&mut self, lost: Duration) {
        self.looked = Instant::now();
        self.before = match &self.turns {
            Some(_) => lost,
            None => self.lost,
        };
    }

    fn look(&mut self) -> Duration {
        let now = Instant::now();
        let lost = match &self.turns {
            Some(turns) => turns.lost(now),
            // A Web Worker's answer comes in on our own thread, so when we're late the answer waits there too.
            None => {
                let passed = now.saturating_duration_since(self.looked);
                self.lost += passed.saturating_sub(self.step() * 2);
                self.looked = now;
                self.lost
            }
        };

        lost.saturating_sub(self.before).min(self.grace)
    }

    fn next_look(&self, until: Instant) -> Instant {
        let now = Instant::now();
        if self.turns.is_some() || until <= now {
            return until;
        }
        until.min(shutdown_deadline(now, self.step()))
    }
}

impl AktorGroup {
    async fn collect(&self) {
        let kill = self.killswitch();
        let grace = self.control.grace;
        let reserve = crate::report::reserve(grace);
        let letting_go = crate::report::letting_go(grace);
        let after = crate::report::after_ends(grace);

        let mut entries = lock(&self.actors).clone();

        let mains = crate::report::shutdown_budget(grace, entries.len());
        let mut runners = {
            let mut state = kill.control.lock();
            state.after_runners = Some(mains.saturating_add(after));
            state.runners.clone()
        };
        for runner in runners.values() {
            runner.stop_by(&kill, StopCause::Requested);
            let until = runner.deadline();
            kill.control.lock().runner_closes_by(until);
        }
        #[cfg(aktor_works)]
        let start_hung = {
            kill.ask_works();
            let left = mains.saturating_add(after);
            let (hung, ()) =
                futures_util::future::join(kill.wait_for_start(left), kill.settle_works(left))
                    .await;
            hung
        };

        let mut unpublished = Vec::new();
        let comes_back = shutdown_deadline(Instant::now(), reserve);
        for (&id, runner) in &runners {
            let mut published = core::pin::pin!(wait_rollback(runner));
            let report = loop {
                let until = runner.deadline();
                let report = bounded(until, published.as_mut()).await;

                if report.is_some() || runner.deadline() <= until {
                    break report;
                }
            };

            match report {
                Some(report) => {
                    runner.comes_back(comes_back).await;
                    unfinished_runner(&kill, id, runner.left_behind(report));
                }
                None => unpublished.push(id),
            }
        }

        kill.control.lock().after_runners = None;

        let mut cutoff = shutdown_deadline(Instant::now(), mains);
        kill.move_deadline(shutdown_deadline(cutoff, after));
        let mut hung = Vec::new();
        let mut waited = kill.control.lock().waited;

        while let Some(entry) = entries.pop() {
            let id = entry.id;
            // The `end` of the actor before can have started a save that calls this one.
            #[cfg(aktor_works)]
            {
                let ends = crate::report::shutdown_budget(grace, entries.len() + 1);
                kill.settle_works(ends.saturating_add(after)).await;
            }
            let may_leave = entries.iter().any(|entry| entry.stuck == AktorStuck::Leave);
            // Only the first actor that hangs gets the long wait, otherwise ten of them wait ten times. When the thread
            // that waited for this one trapped, it's still this one.
            waited &= lock(&entry.patience).is_none();
            let long_wait = match entry.stuck {
                AktorStuck::Leave => !waited,
                AktorStuck::Cancel => false,
            };
            let left = entries.len() + 1;
            let make_room = |cutoff: &mut Instant, from: Instant, long_wait: bool| {
                kill.make_room(cutoff, from, left, long_wait);
            };
            // When a thread trapped while it closed the actors, the page goes on from where that thread was.
            let asked = *lock(&entry.asked).get_or_insert_with(Instant::now);
            make_room(&mut cutoff, asked, long_wait || (may_leave && !waited));

            {
                let mut state = kill.control.lock();
                if state.owner_turns.get(id).is_none() {
                    let turn = EndTurn::Open {
                        patience: long_wait.then_some(cutoff),
                        call_cut: false,
                    };
                    state.owner_turns.insert(id, turn);
                }
            }
            let turns = kill.control.lock().polling.get(id).cloned();
            let mut gives_back = GivesBack::new(turns, grace);
            kill.wake_waiting();
            if !entry.closed.swap(true, Ordering::AcqRel) {
                let close = || entry.owned.close();
                contain(close, &kill, crate::AktorFailureSource::GroupDriver);
            }

            let unconfirmed = AtomicBool::new(false);
            let mut came_back = true;
            let result = {
                let mut outcome = core::pin::pin!(settled(&unconfirmed, entry.ended()));
                let end_time = || kill.control.lock().end_time(id);

                let later = || {
                    let asked = shutdown_deadline(asked, gives_back.look());
                    make_room(&mut cutoff, asked, long_wait || (may_leave && !waited));
                    gives_back.next_look(shutdown_deadline(asked, grace))
                };
                let mut result = bounded_by(Instant::now(), later, &mut outcome).await;
                if result.is_none()
                    && let Some(end) = end_time()
                {
                    make_room(&mut cutoff, end.began, long_wait || (may_leave && !waited));
                    gives_back.starts_over(end.lost);
                    let later = || {
                        let began = shutdown_deadline(end.began, gives_back.look());
                        make_room(&mut cutoff, began, long_wait || (may_leave && !waited));
                        gives_back.next_look(shutdown_deadline(began, grace))
                    };
                    result = bounded_by(Instant::now(), later, &mut outcome).await;
                }

                if result.is_none() {
                    kill.control.lock().past_grace(id);

                    if long_wait {
                        let patience = *lock(&entry.patience).get_or_insert(cutoff);
                        kill.control.lock().waited = true;
                        result = bounded(patience, &mut outcome).await;
                        waited |= result.is_none();
                    }
                }

                if result.is_none() && kill.call_hangs(id) {
                    let now = Instant::now();
                    make_room(&mut cutoff, now, may_leave && !waited);
                    entry.cut(&kill, Cut::Call);
                    kill.wake_waiting();

                    let mut ends = core::pin::pin!(kill.at_its_end(id));
                    let first = select(&mut outcome, &mut ends);
                    let mut came = bounded(shutdown_deadline(now, letting_go), first).await;

                    // Nobody polls the actor, so it isn't stuck in its code. Its thread is just busy with something
                    // else.
                    let gone = unconfirmed.load(Ordering::Relaxed);
                    if came.is_none() && !gone && !kill.control.lock().is_polling(id) {
                        let late = select(&mut outcome, &mut ends);
                        came = bounded(shutdown_deadline(now, grace), late).await;
                    }

                    match came {
                        Some(Either::Left((gone, _))) => result = Some(gone),
                        Some(Either::Right(_)) => {}
                        // It's in blocking code, nobody can cut that. When it comes back its `end` still runs.
                        None => came_back = false,
                    }
                }

                if result.is_none()
                    && came_back
                    && let Some(end) = end_time()
                {
                    make_room(&mut cutoff, end.began, may_leave && !waited);
                    gives_back.starts_over(end.lost);
                    let later = || {
                        let given_back = gives_back.look();
                        let began = shutdown_deadline(end.began, given_back);
                        make_room(&mut cutoff, began, may_leave && !waited);
                        gives_back.next_look(shutdown_deadline(end.until, given_back))
                    };
                    result = bounded_by(Instant::now(), later, &mut outcome).await;
                }

                if result.is_none() && came_back {
                    let gone_by = shutdown_deadline(Instant::now(), reserve);
                    if entry.cut(&kill, Cut::All) {
                        kill.control
                            .lock()
                            .report
                            .set_exit(id, crate::OwnerExit::Terminated);
                        self.forget(id);
                        continue;
                    }

                    result = match entry.stuck {
                        AktorStuck::Cancel => bounded(gone_by, &mut outcome).await,
                        AktorStuck::Leave => None,
                    };
                    if result.is_none() {
                        entry.cut(&kill, Cut::Last);
                        result = bounded(gone_by, &mut outcome).await;
                    }
                }
                result
            };

            waited |= long_wait && result.as_ref().is_some_and(|result| result.ran_past_grace);
            kill.control.lock().waited = waited;

            match result {
                Some(result) => {
                    if let Some(actor) = kill.control.lock().report.actor_mut(id) {
                        actor.owner_outcome(result);
                    }
                    self.forget(id);
                }
                None => hung.push((entry, unconfirmed, came_back)),
            }
        }

        // An actor that came back out of blocking code meanwhile is at its `end` now.
        for (entry, _, came_back) in &hung {
            let end = kill.control.lock().end_time(entry.id);
            if let Some(end) = end.filter(|_| !came_back) {
                let gone = AtomicBool::new(false);
                bounded(end.until, settled(&gone, entry.ended())).await;
            }
        }

        let confirm_until = shutdown_deadline(Instant::now().min(cutoff), reserve);
        let mut publisher_lost = false;
        let mut unsettled = Vec::new();
        for (entry, unconfirmed, came_back) in hung {
            let result = {
                let outcome = settled(&unconfirmed, entry.ended());
                let mut outcome = core::pin::pin!(outcome);
                let mut result = None;
                let mut gone_by = confirm_until;

                if !came_back {
                    if let Some(end) = kill.close_turn(entry.id) {
                        result = bounded(end.until, &mut outcome).await;
                        gone_by = shutdown_deadline(Instant::now(), reserve);
                    }
                    if result.is_none() {
                        entry.cut(&kill, Cut::All);
                        entry.cut(&kill, Cut::Last);
                    }
                }
                if result.is_none() {
                    result = bounded(gone_by, &mut outcome).await;
                }
                result
            };

            if let Some(result) = result {
                if let Some(actor) = kill.control.lock().report.actor_mut(entry.id) {
                    actor.owner_outcome(result);
                }
            } else if unconfirmed.into_inner() {
                publisher_lost = true;
            } else {
                if !entry.left_behind.swap(true, Ordering::AcqRel) {
                    let left_behind = || entry.owned.left_behind();
                    contain(left_behind, &kill, crate::AktorFailureSource::GroupDriver);
                }
                unsettled.push(entry.id);
            }
        }

        if publisher_lost || !unsettled.is_empty() {
            let mut state = kill.control.lock();
            state.left_running(&unsettled, publisher_lost);

            #[cfg(not(target_family = "wasm"))]
            match kill.control.process() {
                AktorProcess::Exit => state.aborting = true,
                AktorProcess::KeepRunning => {}
            }
        }

        let left = core::mem::take(&mut *lock(&self.actors));
        drop(left);

        unpublished_runners(&kill, &mut runners, unpublished, confirm_until).await;
        #[cfg(aktor_works)]
        {
            kill.settle_works(after).await;
            let still_hangs = kill.wait_for_start(after).await;
            if still_hangs || start_hung {
                kill.report_stuck_start();
            }
            #[cfg(not(target_family = "wasm"))]
            if still_hangs {
                self.goes_on_without_start();
            }
            kill.settle_works(after).await;
            kill.takes_no_more_works();
            kill.settle_works(after).await;
        }
        let rolled_back = runners.values().filter(|runner| !runner.is_closed());
        let untaken = rolled_back.map(|runner| kill.untaken_start(runner));
        futures_util::future::join_all(untaken).await;
        notify(self).await;
    }

    /// A failed start normally gives you its error and the process goes on. This `start` never comes back for that, so
    /// with `Exit` the close ends the process.
    #[cfg(all(aktor_works, not(target_family = "wasm")))]
    fn goes_on_without_start(&self) {
        match self.process {
            AktorProcess::Exit => {}
            AktorProcess::KeepRunning => return,
        }

        let kill = self.killswitch();
        self.control.process.get_or_init(|| self.process);
        self.control.lock().observer = Observer::Shutdown;
        super::native::watchdog(&kill);
    }

    fn forget(&self, id: crate::ActorId) {
        let gone: Vec<_> = lock(&self.actors)
            .extract_if(.., |entry| entry.id == id)
            .collect();
        drop(gone);
    }
}

async fn settled(
    unconfirmed: &AtomicBool,
    outcome: impl Future<Output = Option<OwnerOutcome>>,
) -> OwnerOutcome {
    match outcome.await {
        Some(result) if result.retirement.settled() => result,
        _ => {
            // Without a sign from the actor it can still be running, so it isn't safe to close the database it uses.
            unconfirmed.store(true, Ordering::Relaxed);
            core::future::pending().await
        }
    }
}

impl Entry {
    fn cut(&self, kill: &AktorKillSwitch, cut: Cut) -> bool {
        let source = crate::AktorFailureSource::GroupDriver;
        contain(|| self.owned.cut(cut), kill, source.clone());

        let gives_up = match self.stuck {
            AktorStuck::Cancel => Cut::ends(Some(cut)),
            AktorStuck::Leave => false,
        };
        if !gives_up || self.gave_up.swap(true, Ordering::AcqRel) {
            return false;
        }

        let mut gone = false;
        contain(|| gone = self.owned.give_up(), kill, source);
        gone
    }

    /// Whoever polled last gets the wake. That's us, or the page when our thread trapped.
    fn ended(&self) -> impl Future<Output = Option<OwnerOutcome>> + '_ {
        poll_fn(|cx| {
            let outcome = core::mem::replace(&mut *lock(&self.outcome), Outcome::Looking);
            let (outcome, polled) = match outcome {
                Outcome::Waiting(mut future) => match future.as_mut().poll(cx) {
                    Poll::Ready(ended) => (Outcome::Ended(ended), Poll::Ready(ended)),
                    Poll::Pending => (Outcome::Waiting(future), Poll::Pending),
                },
                Outcome::Ended(ended) => (Outcome::Ended(ended), Poll::Ready(ended)),
                Outcome::Looking => (Outcome::Looking, Poll::Pending),
            };

            *lock(&self.outcome) = outcome;
            polled
        })
    }
}

pub async fn notify(group: &AktorGroup) {
    let kill = group.killswitch();
    #[cfg(aktor_dedicated)]
    if kill.control.lock().rollback_here() {
        kill.wake_waiting();
        return;
    }

    kill.rollback_ready().await;
    let observer = kill.control.lock().shutdown_hook.take();

    super::observer::notify_observer(kill, observer).await;
}

impl AktorKillSwitch {
    fn tell_untaken_start(&self) {
        let mut state = self.control.lock();
        if state.observer == Observer::Shutdown || state.shutdown_hook.is_none() {
            return;
        }
        state.observer = Observer::Shutdown;
        drop(state);

        self.runner_dropped();
        self.resume_shutdown();
    }

    async fn untaken_start(&self, runner: &Self) {
        let window = crate::report::callback_window(runner.grace());
        let until = shutdown_deadline(Instant::now(), window);
        let after = crate::report::after_ends(self.grace());
        self.push_deadline(shutdown_deadline(until, after));

        // The caller can drop the start at the same time. Either way we wait for the runner to tell its listener.
        runner.tell_untaken_start();
        if bounded(until, runner.wait_until_closed()).await.is_none() {
            let mut failure = er_new!(
                crate::AktorFailureSource::GroupDriver,
                "the runner didn't finish reporting its start"
            );
            if let Some(line) = runner.control.lock().report.started_line() {
                failure = failure.er_at(line);
            }
            self.fail(AktorFailureInput::from_tree(failure));
        }
    }

    fn make_room(&self, cutoff: &mut Instant, from: Instant, ends: usize, long_wait: bool) {
        let grace = self.control.grace;
        let budget = if long_wait {
            crate::report::shutdown_budget(grace, ends)
        } else {
            crate::report::end_budget(grace, ends)
        };
        let needed = shutdown_deadline(from, budget);

        if needed > *cutoff {
            *cutoff = needed;
            let after = crate::report::after_ends(grace);
            self.push_deadline(shutdown_deadline(needed, after));
        }
    }

    fn call_hangs(&self, id: crate::ActorId) -> bool {
        let mut state = self.control.lock();
        if state.is_worker(id) {
            return false;
        }

        match state.owner_turns.get(id) {
            Some(EndTurn::Open { .. }) => {
                let turn = EndTurn::Open {
                    patience: None,
                    call_cut: true,
                };
                state.owner_turns.insert(id, turn);
                true
            }
            Some(EndTurn::Taken(_) | EndTurn::Closed) | None => false,
        }
    }

    fn close_turn(&self, id: crate::ActorId) -> Option<EndTime> {
        let mut state = self.control.lock();
        let end = state.end_time(id);

        if end.is_none() {
            state.owner_turns.insert(id, EndTurn::Closed);
        }
        end
    }

    async fn at_its_end(&self, id: crate::ActorId) {
        let mut changed = self.control.changes();
        loop {
            if self.control.lock().end_time(id).is_some() {
                return;
            }

            if changed.changed().await.is_err() {
                core::future::pending::<()>().await;
            }
        }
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
        #[cfg(not(target_family = "wasm"))]
        super::native::poke(self);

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

#[cfg(not(target_family = "wasm"))]
pub fn timer(duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let wall_deadline = shutdown_deadline(Instant::now(), duration);

    timer_on(
        wall_deadline,
        #[cfg(all(aktor_tokio, panic = "unwind"))]
        shutdown_deadline(tokio::time::Instant::now().into_std(), duration),
    )
}

/// `at` can come from tokio's clock while a test has it paused.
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

pub async fn bounded<F: Future>(deadline: Instant, future: F) -> Option<F::Output> {
    bounded_by(deadline, || deadline, future).await
}

pub async fn bounded_by<F: Future>(
    mut deadline: Instant,
    mut later: impl FnMut() -> Instant,
    future: F,
) -> Option<F::Output> {
    let mut late = None;
    let mut future = pin!(future);

    poll_fn(|cx| {
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }

        loop {
            let timer = late.get_or_insert_with(|| {
                #[cfg(not(target_family = "wasm"))]
                return timer(deadline.saturating_duration_since(Instant::now()));
                #[cfg(target_family = "wasm")]
                return Box::pin(sleep_until(deadline));
            });
            ready!(timer.as_mut().poll(cx));

            let later = later();
            if later <= deadline {
                return Poll::Ready(None);
            }
            deadline = later;
            late = None;
        }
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
    use futures_util::FutureExt;

    struct Closes<F>(Mutex<Option<F>>);
    impl<F: FnOnce() + Send> Owned for Closes<F> {
        fn close(&self) {
            if let Some(close) = lock(&self.0).take() {
                close();
            }
        }

        fn cut(&self, _: Cut) {}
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

    #[test]
    fn lost_owner_holds_dependency() {
        let writer = OwnerOutcome {
            retirement: crate::OwnerExit::StillRunning,
            init: crate::InitState::Ready,
            ran_past_grace: false,
        };
        let unconfirmed = AtomicBool::new(false);

        let outcome = settled(&unconfirmed, core::future::ready(Some(writer)));
        assert!(outcome.now_or_never().is_none());
        assert!(unconfirmed.into_inner());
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
                        stuck: crate::AktorStuck::Leave,
                    },
                    closes(|| {}),
                    core::future::pending(),
                )
                .er_test()?;
        }

        let kill = group.killswitch();
        kill.stop_with(StopCause::Requested);
        let report = kill.wait_until_closed().await.to_string();
        for name in ["earlier", "later"] {
            let missed = format!("did not start cleanup for {name}");
            assert!(report.contains(&missed), "{report}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn gone_during_another_end() -> ErTest {
        let mut group = AktorGroup::with_grace(Duration::from_millis(10));
        group.start(crate::owner::ThreadBackend::Tokio).er_test()?;

        let (leave, left) = tokio::sync::oneshot::channel();
        let gone = async move {
            left.await.unwrap();
            OwnerOutcome {
                retirement: crate::OwnerExit::Released,
                init: crate::InitState::Ready,
                ran_past_grace: false,
            }
        };
        let owners: [(&str, Box<dyn Owned>, CloseFuture); 2] = [
            ("gone", closes(|| {}), Box::pin(gone)),
            (
                "stuck",
                closes(move || leave.send(()).unwrap()),
                Box::pin(core::future::pending()),
            ),
        ];
        for (name, end, outcome) in owners {
            group.track_member();
            group
                .register_owner(
                    OwnerRegistration {
                        name: name.into(),
                        kind: crate::AktorExecution::TokioTask,
                        stuck: crate::AktorStuck::Leave,
                    },
                    end,
                    outcome,
                )
                .er_test()?;
        }

        let kill = group.killswitch();
        kill.stop_with(StopCause::Requested);
        let report = kill.wait_until_closed().await.to_string();
        assert!(
            !report.contains("did not start cleanup for gone"),
            "{report}"
        );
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
                    stuck: crate::AktorStuck::Leave,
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
        assert_eq!(kill.deadline(), deadlines[0]);
        assert!(!kill.wait_until_closed().await.failed());

        Ok(())
    }
}

/// When the thread is gone, `with` gives you nothing and the actor went with it.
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
    pub stuck: crate::AktorStuck,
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
    /// Also pending when the actor came too late, then only a cut gets it out of there.
    fn take_turn(&self) -> Poll<Option<Instant>> {
        let now = Instant::now();
        let grace = shutdown_deadline(now, self.control.grace);

        let (until, call_cut) = {
            let mut state = self.control.lock();
            if state.finished {
                return Poll::Ready(None);
            }

            let id = self.actor_id();
            match state.owner_turns.get(id).copied() {
                None | Some(EndTurn::Closed) => return Poll::Pending,
                Some(EndTurn::Taken(end)) => (end.until, false),
                Some(EndTurn::Open { patience, call_cut }) => {
                    let until = patience.map_or(grace, |patience| patience.max(grace));
                    let turns = state.polling.get(id);
                    let lost = turns.map_or(Duration::ZERO, |turns| turns.lost(now));
                    let end = EndTime {
                        began: now,
                        until,
                        lost,
                    };

                    state.owner_turns.insert(id, EndTurn::Taken(end));
                    (until, call_cut)
                }
            }
        };

        // The actor can get here long after the group went on without it.
        if call_cut {
            let after = crate::report::after_ends(self.control.grace);
            self.push_deadline(shutdown_deadline(until, after));
            self.wake_waiting();
        }
        Poll::Ready(Some(until))
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn can_end(&self) -> bool {
        let state = self.control.lock();
        state.finished
            || matches!(
                state.owner_turns.get(self.actor_id()),
                Some(EndTurn::Open { .. } | EndTurn::Taken(_))
            )
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub(crate) async fn cleanup_turn(
        &self,
        force: &mut watch::Receiver<Option<Cut>>,
    ) -> Option<Instant> {
        loop {
            if Cut::ends(*force.borrow_and_update()) {
                return None;
            }
            if let Poll::Ready(turn) = self.take_turn() {
                return turn;
            }

            force.changed().await.ok()?;
        }
    }

    #[cfg(any(
        aktor_threads,
        feature = "bevy",
        all(feature = "local", aktor_task),
        aktor_browser_local
    ))]
    pub(crate) fn ends_by(&self, until: Instant) -> Instant {
        let id = self.actor_id();
        let state = self.control.lock();
        let Some((end, turns)) = state.end_time(id).zip(state.polling.get(id)) else {
            return until;
        };

        let lost = turns.lost(Instant::now()).saturating_sub(end.lost);
        shutdown_deadline(until, lost.min(self.control.grace))
    }

    #[cfg(aktor_browser_workers)]
    pub(crate) fn granted_end_deadline(&self) -> Option<Instant> {
        match self.take_turn() {
            Poll::Ready(until) => until,
            Poll::Pending => None,
        }
    }

    #[cfg(any(
        all(feature = "local", aktor_task, not(target_family = "wasm")),
        aktor_browser_local,
    ))]
    pub(crate) async fn local_cleanup_turn(&self) -> Option<Instant> {
        let mut changed = self.control.changes();
        let mut completed = self.control.completes();
        loop {
            if completed.borrow_and_update().is_some() {
                return None;
            }
            if let Poll::Ready(turn) = self.take_turn() {
                return turn;
            }

            tokio::select! {
                result = changed.changed() => result.ok()?,
                _ = completed.changed() => return None,
            }
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy"))]
pub async fn end_within<F: Future>(
    until: Instant,
    kill: &AktorKillSwitch,
    stuck: crate::AktorStuck,
    end: F,
) -> Option<F::Output> {
    if Instant::now() >= until {
        return None;
    }
    match stuck {
        crate::AktorStuck::Cancel => bounded_by(until, || kill.ends_by(until), end).await,
        crate::AktorStuck::Leave => Some(end.await),
    }
}
