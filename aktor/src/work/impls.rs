use super::*;
use crate::group::telling::{Told, Unheard};
#[cfg(aktor_browser_threads)]
use crate::js::JsData;
use crate::{
    AktorAt,
    group::shutdown::timer_at,
    group::turns::Asks,
    group::{WeakKill, shutdown_deadline},
    lock::{self, lock},
    panic::{caught, panic_report},
    report::{NotDone, Verdict, said},
    slot::{Bell, WaitedOn},
    waker::{Payload, heard_by},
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

impl Work {
    pub fn new(
        name: String,
        kind: AktorExecution,
        life: AktorLife,
        at_stop: AktorAtStop,
        caller: &'static Location<'static>,
        kill: &crate::AktorKillSwitch,
    ) -> Arc<Self> {
        Arc::new(Self {
            name,
            kind,
            id: kill.actor_id(),
            caller,
            life,
            group: lock::new(kill.downgrade()),
            at_stop,
            grace: kill.grace(),
            #[cfg(any(aktor_dedicated, aktor_browser_threads))]
            blocking: AtomicBool::new(false),
            fate: lock::new(None),
            late: AtomicBool::new(false),
            done: AtomicBool::new(false),
            named: AtomicBool::new(false),
            settled: AtomicBool::new(false),
            ending: SetOnce::default(),
            gone: AtomicBool::new(false),
            stop: StopFlag::default(),
            over: StopFlag::default(),
            at_cut: StopFlag::default(),
            #[cfg(not(target_family = "wasm"))]
            called: StopFlag::default(),
            ran: AtomicBool::new(false),
            heard: AtomicBool::new(false),
            times: lock::new(None),
            turns: Arc::new(Turns::new(kill.grace())),
            said: lock::new(String::new()),
            unheard: lock::new(None),
            asked: AtomicBool::new(false),
            waited_on: WaitedOn::new(),
            #[cfg(not(target_family = "wasm"))]
            threads: lock::new(Vec::new()),
            #[cfg(aktor_dedicated)]
            closes: lock::new(Vec::new()),
        })
    }

    pub fn group(&self) -> Option<crate::AktorKillSwitch> {
        lock(&self.group).upgrade()
    }

    pub fn weak_group(&self) -> WeakKill {
        lock(&self.group).clone()
    }

    pub fn moves_to(&self, app: &crate::AktorKillSwitch) {
        *lock(&self.group) = app.downgrade();
    }

    /// `None` while an actor runs inside of its body, that one has its own stop and its own report.
    pub fn current() -> Option<Arc<Self>> {
        Self::with_current(|work| work.cloned())
    }

    /// `CURRENT` is empty while `run` runs, so none of the user's code can run in there.
    fn with_current<T>(run: impl FnOnce(Option<&Arc<Self>>) -> T) -> T {
        look(&CURRENT, |work| run(work.filter(|_| !actor_is_here())))
    }

    pub fn is_cut_here() -> bool {
        Self::with_current(|work| work.is_some_and(|work| work.is_cut()))
    }

    pub fn enter(self: &Arc<Self>) -> Inside {
        Inside {
            outer: swap(&CURRENT, Some(self.clone())),
            #[cfg(any(aktor_threads, feature = "bevy"))]
            _actor: crate::owner_tasks::aside(),
            #[cfg(feature = "local")]
            _local: crate::stopping::aside(),
        }
    }

    pub fn beside() -> Option<Arc<Self>> {
        look(&BESIDE, |work| work.cloned())
    }

    pub fn hearing<R>(self: &Arc<Self>, action: impl FnOnce() -> R) -> R {
        let _beside = Beside(swap(&BESIDE, Some(self.clone())));
        let work = self.clone();
        heard_by(move |payload| work.caught(payload), action)
    }

    /// The user's code in here can close the app, and that has to find out it can't wait for this thread.
    #[cfg(aktor_dedicated)]
    pub fn stays_beside(self: &Arc<Self>) -> impl Drop + use<> {
        Beside(swap(&BESIDE, Some(self.clone())))
    }

    /// The work this thread belongs to, when `closing` waits for that one. Waiting for the close in here would hang.
    #[cfg(aktor_dedicated)]
    pub fn that_holds_up(closing: &crate::AktorKillSwitch) -> Option<Arc<Self>> {
        let work = Self::here().filter(|work| !work.cant_wait())?;
        let home = work.group()?;

        (home.same_group(closing) || home.app().same_group(closing)).then_some(work)
    }

    /// When there was no thread for a close, it waits in `closes` until this work is over. A body that blocks until
    /// that app is closed has to run it itself, or both wait for each other.
    #[cfg(aktor_dedicated)]
    pub fn closing_here() -> Option<CloseFuture<()>> {
        let work = Self::here()?;
        lock(&work.closes).pop()
    }

    #[cfg(aktor_dedicated)]
    fn take_closes(&self) -> Vec<CloseFuture<()>> {
        core::mem::take(&mut *lock(&self.closes))
    }

    /// You get it back when this work is over already, then nobody would run it anymore.
    #[cfg(aktor_dedicated)]
    pub fn closes_after(&self, closing: CloseFuture<()>) -> Option<CloseFuture<()>> {
        let mut closes = lock(&self.closes);
        if self.is_over() {
            return Some(closing);
        }

        closes.push(closing);
        None
    }

    pub fn is_in(&self, group: &crate::AktorKillSwitch) -> bool {
        let home = self.group();
        home.is_some_and(|home| home.same_group(group))
    }

    pub fn runs(&self) {
        self.ran.store(true, Ordering::Release);
    }

    pub fn has_run(&self) -> bool {
        self.ran.load(Ordering::Acquire)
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

    /// Nothing else runs on the thread of an `aktor_thread`, so a promise in there never comes back.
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

    /// `None` when the work that polls this gets cut first.
    ///
    /// After the body heard that once, the next wait in async code never comes back, and there the body gets dropped.
    /// Otherwise a loop that doesn't look at the answer keeps its thread forever.
    pub async fn unless_cut<F: Future>(wait: F) -> Option<F::Output> {
        let mut wait = pin!(wait);
        let mut cut = None::<UntilCut>;

        poll_fn(|cx| {
            if let Some(cut) = Self::hears_cut(cut.is_some()) {
                return cut.map(|()| None);
            }
            if let Poll::Ready(value) = wait.as_mut().poll(cx) {
                return Poll::Ready(Some(value));
            }

            // We need a wake of our own. At the cut only the body gets polled, and a `FuturesUnordered` or `block_on`
            // in there skips us without one. The wait can also move to another work after its first poll.
            let Some(work) = Self::current() else {
                cut = None;
                return Poll::Pending;
            };
            let cut = match &mut cut {
                Some(cut) if Arc::ptr_eq(&cut.work, &work) => cut,
                cut => cut.insert(work.until_cut()),
            };
            ready!(Pin::new(cut).poll(cx));
            work.heard.store(true, Ordering::Relaxed);
            Poll::Ready(None)
        })
        .await
    }

    /// The same for a bell or a slot, `wait` has to arm the bell before it's pending. A `MustFinish` hears the stop
    /// here long before its cut, or a save that sleeps on a bell sleeps through its whole grace.
    pub async fn unless_stopped<F: Future>(bell: &Arc<Bell>, wait: F) -> Option<F::Output> {
        let mut wait = pin!(wait);
        let mut waited = false;

        poll_fn(|cx| {
            if let Some(cut) = Self::hears_cut(waited) {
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
                work.waited_on.rings(bell);
                if !work.stop.is_stopping() {
                    return Poll::Pending;
                }

                if work.is_cut() {
                    work.heard.store(true, Ordering::Relaxed);
                }
                Poll::Ready(None)
            })
        })
        .await
    }

    /// Only the first wait after the cut hears it, and one that waited already. The others stay pending.
    fn hears_cut(waited: bool) -> Option<Poll<()>> {
        Self::with_current(|work| {
            let work = work.filter(|work| work.is_cut())?;
            let first = !work.heard.swap(true, Ordering::Relaxed);

            Some(match first || waited || work.blocks() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            })
        })
    }

    pub(crate) fn ends_with(&self, ending: Weak<dyn GivesUp>) {
        self.ending.get_or_init(|| ending);
    }

    pub fn ends(&self) {
        self.done.store(true, Ordering::Release);
    }

    pub fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    /// True the first time. When a browser thread traps while it closes, the page starts over with who's left and asks
    /// again.
    pub fn is_named_now(&self) -> bool {
        !self.named.swap(true, Ordering::Relaxed)
    }

    /// A `CantStop` only counts when its `end` is what hangs.
    pub fn hangs(&self) -> bool {
        !self.is_gone() && (!self.cant_wait() || self.named.load(Ordering::Relaxed))
    }

    pub fn is_settled(&self) -> bool {
        self.settled.load(Ordering::Acquire)
    }

    /// A `CantStop` can hang in its body, but its `end` still gets its time.
    pub fn cant_wait(&self) -> bool {
        match self.at_stop {
            AktorAtStop::CantStop => !self.is_done() || self.is_settled() || self.is_over(),
            AktorAtStop::CanBeCut | AktorAtStop::MustFinish => false,
        }
    }

    pub fn here() -> Option<Arc<Self>> {
        let on_its_thread = || look(&THREAD, |work| work.cloned());
        Self::current().or_else(Self::beside).or_else(on_its_thread)
    }

    #[cfg(aktor_tokio)]
    pub fn takes_thread(self: &Arc<Self>) {
        drop(swap(&THREAD, Some(self.clone())));
    }

    #[cfg(aktor_tokio)]
    pub fn leaves_thread() {
        drop(swap(&THREAD, None));
    }

    #[cfg(aktor_dedicated)]
    pub fn has_thread(self: &Arc<Self>) -> HasThread {
        HasThread(swap(&THREAD, Some(self.clone())))
    }

    pub fn ask(self: &Arc<Self>) {
        self.ask_since(Instant::now());
    }

    /// The app closes already. What a late one starts in its own `end` shares its grace, because an `end` that always
    /// starts the next one would keep the app from ever closing.
    pub fn starts_late(self: &Arc<Self>) {
        self.late.store(true, Ordering::Relaxed);
        let before = Self::beside().filter(|before| before.late.load(Ordering::Relaxed));
        self.ask_since(before.map_or_else(Instant::now, |before| before.asked_at()));
    }

    fn ask_since(self: &Arc<Self>, asked: Instant) {
        let cut = match self.at_stop {
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => Instant::now(),
            AktorAtStop::MustFinish => shutdown_deadline(asked, self.grace),
        };
        self.stop_by(asked, cut);
    }

    /// Its group can be closing already and just didn't get to this one yet.
    pub fn stopped_early(self: &Arc<Self>) -> bool {
        if self.group().is_none_or(|kill| kill.is_closing()) {
            self.ask();
        }
        self.is_cut()
    }

    pub fn never_runs(self: &Arc<Self>, fate: Fate) {
        *lock(&self.fate) = Some(fate);
        self.cut();
    }

    #[cfg(aktor_browser_threads)]
    pub(crate) fn starter_crashed(self: &Arc<Self>, crash: &JsData) {
        if self.is_done() {
            return;
        }

        if !self.stop.is_stopping() {
            *lock(&self.fate) = Some(Fate::StarterCrashed(crash.to_string()));
        }
        self.ask();
    }

    pub fn fate(&self) -> Option<Fate> {
        lock(&self.fate).clone()
    }

    /// Nobody would wait for a thread it gets now, so its `end` runs right where it was started.
    pub fn is_too_late(&self) -> bool {
        *lock(&self.fate) == Some(Fate::TooLate)
    }

    pub fn cut(self: &Arc<Self>) {
        let now = Instant::now();
        self.stop_by(now, now);
    }

    fn stop_by(self: &Arc<Self>, asked: Instant, cut: Instant) {
        if let Some(poke) = self.turns.ask(Asks::Closing, Instant::now()) {
            poke.wake();
        }
        let given_back = self.given_back();
        let cut_now = {
            let mut times = lock(&self.times);
            let times = times.get_or_insert(Times { asked, cut });
            times.cut = times.cut.min(cut);

            let now = Instant::now();
            cut <= now || shutdown_deadline(times.cut, given_back) <= now
        };

        if self.stop.raise(|payload| self.caught(payload)) {
            #[cfg(not(target_family = "wasm"))]
            self.start_callbacks();
            #[cfg(target_family = "wasm")]
            if self.is_gone() && self.stop.has_callbacks() {
                let work = self.clone();
                wasm_bindgen_futures::spawn_local(async move { work.run_callbacks() });
            }
        }
        if cut_now {
            self.at_cut.raise(|payload| self.caught(payload));
        }
        self.waited_on.stopped(|payload| self.caught(payload));
    }

    pub fn is_cut(&self) -> bool {
        self.stop.is_stopping() && self.cut_at().is_some_and(|cut| cut <= Instant::now())
    }

    pub fn cut_at(&self) -> Option<Instant> {
        let cut = lock(&self.times).map(|times| times.cut)?;
        if self.at_cut.is_stopping() {
            return Some(cut);
        }
        Some(shutdown_deadline(cut, self.given_back()))
    }

    /// What a save lost while it waited for its thread, up to one more grace.
    fn given_back(&self) -> Duration {
        match self.at_stop {
            AktorAtStop::MustFinish => self.turns.lost(Instant::now()).min(self.grace),
            AktorAtStop::CanBeCut | AktorAtStop::CantStop => Duration::ZERO,
        }
    }

    /// `CanBeCut` can be in the middle of something, so it has the whole grace to come out, with its `end`.
    /// `MustFinish` used that up already and only gets what's reserved for the report.
    pub fn out_by(&self) -> Instant {
        if self.cant_wait() {
            return self.asked_at();
        }

        let asked = shutdown_deadline(self.asked_at(), self.given_back());
        shutdown_deadline(asked, crate::report::end_budget(self.grace, 1))
    }

    fn asked_at(&self) -> Instant {
        lock(&self.times).map_or_else(Instant::now, |times| times.asked)
    }

    pub fn closed_by_quit(&self) -> bool {
        let asked = lock(&self.times).map(|times| times.asked);
        self.group().is_some_and(|kill| kill.quit_ended(asked))
    }

    #[cfg(not(target_family = "wasm"))]
    fn start_callbacks(self: &Arc<Self>) {
        if !self.stop.has_callbacks() {
            self.called.raise(|payload| self.caught(payload));
            return;
        }

        let work = self.clone();
        let mut threads = lock(&self.threads);
        let callbacks = Builder::new()
            .name("aktor stop callbacks".into())
            .spawn(move || work.run_callbacks());
        match callbacks {
            Ok(thread) if self.is_over() || self.is_gone() => drop(thread),
            Ok(thread) => threads.push(thread),
            Err(error) => {
                drop(threads);
                self.tell(er_new!(self.source(AktorAt::OnStop), error).er_at(self.caller));
                self.run_callbacks();
            }
        }
    }

    pub fn run_callbacks(self: &Arc<Self>) {
        while let Some(callback) = self.stop.next_callback() {
            self.contain(AktorAt::OnStop, callback);
        }

        #[cfg(not(target_family = "wasm"))]
        self.called.raise(|payload| self.caught(payload));
    }

    /// This only waits the grace for a callback that hangs.
    pub async fn callbacks_done(self: &Arc<Self>) {
        if !self.stop.is_stopping() {
            return;
        }

        #[cfg(not(target_family = "wasm"))]
        if !self.called.is_stopping() {
            let until = shutdown_deadline(self.asked_at(), self.grace);
            crate::group::shutdown::bounded(until, self.called.stopped()).await;
        }
        #[cfg(target_family = "wasm")]
        self.run_callbacks();
    }

    pub(crate) fn source(&self, phase: AktorAt) -> AktorFailureSource<()> {
        AktorFailureSource::work(self.name.clone(), self.kind, phase)
    }

    pub(crate) fn contain(self: &Arc<Self>, phase: AktorAt, action: impl FnOnce()) {
        if let Err(panics) = caught(|| self.hearing(action)) {
            self.tell(er_new!(self.source(phase), panics).er_at(self.caller));
        }
    }

    pub fn caught(&self, payload: Payload) {
        let source = self.source(AktorAt::Body);
        self.tell(er_new!(source, panic_report(payload)).er_at(self.caller));
    }

    pub(crate) fn tell(&self, failure: Trouble) {
        let hangs = failure.er_contains::<NotDone>();
        let owner = self.group();

        match (owner, self.life) {
            (Some(owner), AktorLife::EndsOwner | AktorLife::OwnerNeedsIt) => {
                owner.work_failed(AktorFailureInput::from_tree(failure));
            }
            (Some(owner), AktorLife::UntilDropped | AktorLife::UntilDone) if hangs => {
                owner.fail(AktorFailureInput::from_tree(failure));
            }
            _ => self.tells_app(self.told(said(&failure))),
        }
    }

    /// Runs on the work's own thread after `end`, so it's only over when somebody joined that thread.
    #[cfg(not(target_family = "wasm"))]
    pub fn settled(self: &Arc<Self>) {
        self.settled.store(true, Ordering::Release);
        let Some(threads) = self.take_threads() else {
            return self.finished();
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

            work.finished();
        });
        if let Err(error) = joins {
            self.tell(er_new!(self.source(AktorAt::End), error).er_at(self.caller));
            self.finished();
        }
    }
    #[cfg(target_family = "wasm")]
    pub fn settled(&self) {
        self.settled.store(true, Ordering::Release);
        self.gone.store(true, Ordering::Release);
        self.finished();
    }

    /// Once `gone` is set under this lock, any callback on a stop token somebody kept runs on its own.
    #[cfg(not(target_family = "wasm"))]
    fn take_threads(&self) -> Option<Vec<std::thread::JoinHandle<()>>> {
        let mut threads = lock(&self.threads);
        if threads.is_empty() {
            self.gone.store(true, Ordering::Release);
            return None;
        }

        Some(core::mem::take(&mut *threads))
    }

    fn finished(&self) {
        self.over.raise(|payload| self.caught(payload));
        if self.is_gone()
            && let Some(kill) = self.group()
        {
            kill.work_gone(self.id);
            #[cfg(not(target_family = "wasm"))]
            crate::group::poke(&kill);
        }
        #[cfg(aktor_dedicated)]
        for closing in self.take_closes() {
            crate::executor::aktor_block_on(closing);
        }
    }

    pub fn leave_unheard(&self, told: Told) {
        *lock(&self.unheard) = Some(told);
    }

    pub fn take_unheard(&self) -> Option<Told> {
        lock(&self.unheard).take()
    }

    pub fn claim_result(&self) -> bool {
        !self.asked.swap(true, Ordering::AcqRel)
    }

    pub fn release_result(self: &Arc<Self>) {
        self.asked.store(false, Ordering::Release);
        if lock(&self.unheard).is_some() {
            self.tells_unless_asked();
        }
    }

    pub fn tells_unless_asked(self: &Arc<Self>) {
        let unheard: Arc<dyn Unheard> = self.clone();
        match self.group() {
            Some(owner) => owner.tell_unless_asked(Arc::downgrade(&unheard)),
            None => {
                if let Some(told) = self.untaken() {
                    self.tells_app(told);
                }
            }
        }
    }

    pub fn told(&self, (verdict, report): (Verdict, String)) -> Told {
        let what = match self.source(AktorAt::Body) {
            AktorFailureSource::Thread { .. } => crate::AktorWhat::Thread,
            _ => crate::AktorWhat::Task,
        };

        let failure = crate::AktorFailure::new(self.name.clone(), what, Some(self.caller), verdict);
        (failure, report)
    }

    pub fn tells_app(&self, told: Told) {
        match self.group() {
            Some(owner) => owner.tell(told),
            None => crate::group::telling::tell_open(told),
        }
    }

    pub fn is_over(&self) -> bool {
        self.over.is_stopping()
    }

    pub fn is_gone(&self) -> bool {
        self.gone.load(Ordering::Acquire)
    }

    /// `end` is the user's and can hang too, so it gets a thread of its own.
    #[cfg(not(target_family = "wasm"))]
    pub async fn leave(&self, gave_up: GaveUp, until: Instant) {
        let came_back = match gave_up {
            GaveUp::Tells(tells_end) => {
                let told = self.on_a_thread(tells_end, until).await;
                if told.is_none() && self.at_stop == AktorAtStop::CantStop && self.is_named_now() {
                    let trouble = er_new!(self.source(AktorAt::End), NotDone::of(self));
                    self.tell(trouble.er_at(self.caller));
                }
                self.comes_back(told != Some(false))
            }
            GaveUp::Nothing => false,
            GaveUp::CameBack => true,
        };
        if came_back {
            return;
        }
        self.over.raise(|payload| self.caught(payload));

        #[cfg(aktor_dedicated)]
        for closing in self.take_closes() {
            let close = move || {
                crate::executor::aktor_block_on(closing);
                true
            };
            self.on_a_thread(Box::new(close), until).await;
        }
    }
    #[cfg(target_family = "wasm")]
    pub async fn leave(self: &Arc<Self>, gave_up: GaveUp, _: Instant) {
        let came_back = match gave_up {
            GaveUp::Tells(tells_end) => {
                let mut told = true;
                self.contain(AktorAt::End, || told = tells_end());
                self.comes_back(told)
            }
            GaveUp::Nothing => false,
            GaveUp::CameBack => true,
        };
        if !came_back {
            self.over.raise(|payload| self.caught(payload));
        }
    }

    /// Only for a `CantStop`. The others had their whole grace, so for them it's too late.
    fn comes_back(&self, told: bool) -> bool {
        match self.at_stop {
            AktorAtStop::CantStop => !told,
            AktorAtStop::CanBeCut | AktorAtStop::MustFinish => false,
        }
    }

    #[cfg(not(target_family = "wasm"))]
    async fn on_a_thread(&self, tells_end: TellsEnd, until: Instant) -> Option<bool> {
        let (told, heard) = tokio::sync::oneshot::channel();
        let tell = move || {
            let _ = told.send(tells_end());
        };

        let parked = Arc::new(lock::new(Some(tell)));
        let there = parked.clone();
        let started = crate::group::start_reaper(move || {
            let tell = lock(&there).take();
            if let Some(tell) = tell {
                tell();
            }
        });
        if let Err(error) = started {
            self.tell(er_new!(self.source(AktorAt::End), error).er_at(self.caller));
            let tell = lock(&parked).take();
            if let Some(tell) = tell {
                tell();
            }
        }

        match crate::group::shutdown::bounded(until, heard).await? {
            Ok(told) => Some(told),
            Err(error) => {
                self.tell(er_new!(self.source(AktorAt::End), error).er_at(self.caller));
                None
            }
        }
    }

    pub fn give_up(&self, cant_wait: bool) -> GaveUp {
        let settled = self.is_settled();
        // Its `end` is through, but a `spawn_blocking` or an `on_stop` callback still runs.
        let ending = self.ending().filter(|_| !settled);
        let phase = if settled {
            self.after_end()
        } else if ending.is_some() && self.is_done() {
            AktorAt::End
        } else {
            AktorAt::Body
        };
        let trouble = er_new!(self.source(phase), NotDone::of(self));
        let trouble = trouble.er_at(self.caller);

        let Some(ending) = ending else {
            if !cant_wait && self.is_named_now() {
                self.tell(trouble);
            }
            return GaveUp::Nothing;
        };
        match ending.clone().leave_body(trouble) {
            Ok(tells_end) => GaveUp::Tells(tells_end),
            Err(_) if cant_wait => GaveUp::CameBack,
            Err(trouble) => {
                if self.is_named_now() {
                    ending.leave_end(trouble);
                }
                GaveUp::Nothing
            }
        }
    }

    fn after_end(&self) -> AktorAt {
        #[cfg(not(target_family = "wasm"))]
        if self.stop.is_stopping() && !self.called.is_stopping() {
            return AktorAt::OnStop;
        }

        AktorAt::Drop
    }

    fn ending(&self) -> Option<Arc<dyn GivesUp>> {
        self.ending.get().and_then(Weak::upgrade)
    }

    /// Its thread is gone with everything on it, so this thread runs `end`.
    #[cfg(aktor_browser_threads)]
    pub(crate) fn trapped(self: &Arc<Self>, error: JsData) {
        let phase = if self.is_done() {
            AktorAt::End
        } else {
            AktorAt::Body
        };
        let trouble = er_new!(self.source(phase), ThreadTrapped { error }).er_at(self.caller);

        match self.ending() {
            // It was over before the trap, so `end` doesn't hear this one.
            _ if self.is_settled() => {
                self.tells_app(self.told(said(&trouble)));
            }
            Some(ending) => ending.trapped(trouble),
            None => self.tell(trouble),
        }
        self.settled();
    }

    pub fn said_last(&self, report: &str) {
        let mut said = lock(&self.said);
        if !said.is_empty() {
            said.push('\n');
        }
        said.push_str(report);
    }

    pub fn said(&self) -> String {
        lock(&self.said).clone()
    }
}

impl Future for UntilCut {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;

        // Listen before looking, so a stop from now on polls us again.
        ready!(this.work.stop.listen(&mut this.stopping, cx));
        let cutting = this.work.at_cut.listen(&mut this.cutting, cx);
        if cutting.is_ready() {
            return Poll::Ready(());
        }

        loop {
            let Some(until) = this.work.cut_at() else {
                return Poll::Pending;
            };
            if until <= Instant::now() {
                break;
            }

            let (at, timer) = this.timer.get_or_insert_with(|| (until, timer_at(until)));
            ready!(timer.as_mut().poll(cx));
            if until <= *at {
                break;
            }
            this.timer = None;
        }
        // A timer can be a little early, and the body's waits look at the clock. So cut it here, then they all hear it.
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
    pub fn here(cx: &Context<'_>) -> Option<Self> {
        let work = Work::current().filter(|work| work.blocks())?;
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

fn actor_is_here() -> bool {
    #[cfg(feature = "local")]
    let local = crate::stopping::is_here();
    #[cfg(not(feature = "local"))]
    let local = false;

    #[cfg(any(aktor_threads, feature = "bevy"))]
    let native = crate::owner_tasks::is_here();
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
impl Drop for HasThread {
    fn drop(&mut self) {
        drop(swap(&THREAD, self.0.take()));
    }
}
impl Drop for Beside {
    fn drop(&mut self) {
        drop(swap(&BESIDE, self.0.take()));
    }
}

impl Unheard for Work {
    fn untaken(&self) -> Option<Told> {
        match self.asked.load(Ordering::Acquire) {
            true => None,
            false => self.take_unheard(),
        }
    }
}

shows! {
    [] Work (work => name: work.name);
    [] UntilCut;
    [] Inside;
    [] GaveUp;
}
#[cfg(aktor_dedicated)]
shows! {
    [] HasThread;
}
