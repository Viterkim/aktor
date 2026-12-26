use super::*;
use crate::{
    AktorInstant,
    panic::{caught, lines},
    report::{Panicked, Verdict, tell_open},
};
use core::{pin::pin, time::Duration};
use er::*;
use futures_util::future::select;
use std::panic::AssertUnwindSafe;
use wasm_bindgen_futures::spawn_local;

const IDLE: Duration = Duration::from_secs(30);

pub fn seat(id: u32) -> Option<Arc<Seat>> {
    SEATS.guard().get(&id).cloned()
}

pub fn next_id() -> u32 {
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub fn launch(job: Arc<Job>) {
    Asked::new(job).launch();
}

pub fn on_page() -> bool {
    runtime::thread() == 0
}

pub fn any_crashed() -> bool {
    WITH_JS[1].load(Ordering::Relaxed) != 0
}

pub fn catch_trap(action: impl FnOnce()) -> Result<(), Vec<Panicked>> {
    let mut action = AssertUnwindSafe(Some(action));
    let run = &mut move || {
        if let Some(action) = action.take() {
            action();
        }
    };
    let trapped = runtime::catch_trap(run, wasm_bindgen::exports(), wasm_bindgen::memory());

    match trapped {
        Some(trapped) => {
            WITH_JS[1].fetch_add(1, Ordering::Relaxed);
            Err(vec![trap(JsValue::from(trapped).into())])
        }
        None => Ok(()),
    }
}

/// A trap goes on through this, the thread is broken after it.
#[cfg(panic = "unwind")]
pub fn catch_thrown(run: &mut dyn FnMut()) -> Option<Panicked> {
    let mut run = AssertUnwindSafe(run);
    let thrown = runtime::catch_thrown(&mut move || {
        let run = &mut run;
        (run.0)();
    })?;

    let thrown = JsData::from(JsValue::from(thrown));
    Some(match &thrown.panic {
        Some(panic) => panic.clone(),
        None => Panicked {
            text: format!("JS threw {thrown}"),
            at: None,
        },
    })
}

fn trap(trapped: JsData) -> Panicked {
    trapped.panic.clone().unwrap_or_else(|| Panicked {
        text: trapped.to_string(),
        at: None,
    })
}

pub fn trap_in(tree: &ErTree<crate::AktorFailureSource<()>>) -> Option<&JsData> {
    use crate::{
        group::OpeningThreadCrashed, owner::BrowserThreadErr, setup::work::ThreadErr,
        work::ThreadTrapped,
    };

    if let Some(ThreadErr::Trapped(error)) = tree.er_find() {
        return Some(error);
    }
    if let Some(BrowserThreadErr::Trapped(error)) = tree.er_find() {
        return Some(error);
    }
    if let Some(ThreadTrapped { error }) = tree.er_find() {
        return Some(error);
    }
    tree.er_find()
        .map(|crashed: &OpeningThreadCrashed| &crashed.error)
}

impl From<&JsData> for Verdict {
    fn from(trapped: &JsData) -> Self {
        match &trapped.panic {
            Some(panic) => panic.into(),
            None => crate::AktorHow::Crashed.into(),
        }
    }
}

pub fn lives_here(work: &Arc<Work>) {
    let thread = runtime::thread();
    if thread == 0 {
        return;
    }

    forget_over(thread);
    LOCAL.guard().push((thread, work.clone()));
}

fn forget_over(thread: u32) {
    let over: Vec<_> = LOCAL
        .guard()
        .extract_if(.., |(at, work)| *at == thread && work.is_over())
        .collect();
    drop(over);
}

pub fn started_here(work: &Arc<Work>) {
    let thread = runtime::thread();
    if thread == 0 {
        return;
    }

    let starter = Work::current().or_else(Work::beside);
    let starter = starter.map(|starter| Arc::downgrade(&starter));
    let mut started = STARTED.guard();
    started.retain(|started| started.work.strong_count() != 0);
    started.push(StartedHere {
        thread,
        starter,
        work: Arc::downgrade(work),
    });
}

pub fn drives(group: Driven) -> Option<Drives> {
    let thread = runtime::thread();
    if thread == 0 {
        return None;
    }

    let id = next_id();
    DRIVEN.guard().insert(id, (thread, group));
    Some(Drives(id))
}
impl Drop for Drives {
    fn drop(&mut self) {
        DRIVEN.guard().remove(&self.0);
    }
}

impl Asked {
    pub fn new(job: Arc<Job>) -> Self {
        let id = next_id();
        ASKED.guard().insert(id, (runtime::thread(), job));
        Self(id)
    }

    /// The job's `end` runs right here, on the caller's thread.
    pub fn refuse(self) {
        let asked = ASKED.guard().remove(&self.0);
        if let Some((_, job)) = asked {
            job.lose(Lost::Unstarted);
        }
    }

    pub fn launch(self) {
        let Self(id) = self;
        let job = ASKED.guard().get(&id).map(|(_, job)| job.clone());
        let Some(job) = job else {
            return;
        };

        let there = match job.place {
            Place::Own => hire(&job),
            // Another task can hold up that worker, so the page still has to hear of this job.
            Place::Shared(workers) => {
                hosts::join(&job, workers);
                false
            }
        };
        if there {
            ASKED.guard().remove(&id);
        } else if on_page() {
            ASKED.guard().remove(&id);
            place(job);
        } else {
            runtime::ask(id);
        }
    }
}

fn place(job: Arc<Job>) {
    match job.place {
        Place::Own => open(job),
        Place::Shared(_) if job.given.load(Ordering::Acquire) => lose_at_stop(job),
        Place::Shared(workers) => hosts::share(job, workers),
    }
}

fn hire(job: &Arc<Job>) -> bool {
    let Some(app) = job.app.as_ref().and_then(WeakKill::upgrade) else {
        return false;
    };

    while let Some(seat) = app.take_idle() {
        if seat.give(job) {
            return true;
        }
    }
    false
}

/// Whoever started the job can still hold a lock that its `end` takes.
pub fn lose_later(job: Arc<Job>, lost: Lost) {
    spawn_local(async move { job.lose(lost) });
}

pub fn open(job: Arc<Job>) {
    crate::panic::listen();
    let stopped = job.work.as_ref().is_some_and(|work| work.is_cut());
    let closed = job.app.as_ref().is_some_and(|app| app.upgrade().is_none());
    if stopped || closed {
        lose_later(job, Lost::Unstarted);
        return;
    }
    if hire(&job) {
        return;
    }

    let id = next_id();
    let seat = Seat {
        id,
        app: job.app.clone(),
        sleeper: Sleeper::default(),
        desk: lock::new(Desk {
            next: Some(job.clone()),
            ..Desk::default()
        }),
    };
    SEATS.guard().insert(id, Arc::new(seat));

    let opened = PAGE.with(|(open, died)| {
        runtime::open(
            id,
            &job.name,
            &browser_program(),
            wasm_bindgen::module(),
            wasm_bindgen::memory(),
            WITH_JS.as_ptr() as u32,
            cfg!(panic = "unwind"),
            BUILD,
            open,
            died,
        )
    });
    if let Err(error) = opened {
        spawn_local(async move { died(id, error, false) });
        return;
    }

    lose_at_stop(job);
}

pub fn lose_at_stop(job: Arc<Job>) {
    if let Some(work) = job.work.clone() {
        spawn_local(async move {
            select(pin!(work.until_cut()), pin!(work.over.stopped())).await;
            job.lose(Lost::Unstarted);
        });
    }
}

pub fn page() -> (OnOpen, OnDied) {
    let asked = |id: u32| {
        let asked = ASKED.guard().remove(&id);
        if let Some((_, job)) = asked {
            place(job);
        }
    };

    (Closure::new(asked), Closure::new(died))
}

fn died(id: u32, error: JsValue, ready: bool) {
    let mut broke = Vec::new();
    if let Err(panics) = caught(|| clean_up(id, &error, ready, &mut broke)) {
        broke.extend(panics);
    }
    if broke.is_empty() {
        return;
    }

    broke.dedup();
    let said = JsData::from(error);
    let verdict = Verdict::from(&said);
    let report = format!(
        "a browser thread crashed, and the page couldn't clean up everything after it\n{said}\n{}",
        lines(&broke)
    );
    let what = crate::AktorWhat::Thread;
    tell_open(String::new(), what, None, (verdict, report));
}

fn clean_up(id: u32, error: &JsValue, ready: bool, broke: &mut Vec<Panicked>) {
    // Look before anybody hears of the crash. After that the starters on this thread look like they're through.
    let started: Vec<_> = STARTED
        .guard()
        .extract_if(.., |started| started.thread == id)
        .collect();
    let took: Vec<_> = started
        .into_iter()
        .filter(|started| !started.starter_is_through())
        .collect();

    let local: Vec<_> = LOCAL
        .guard()
        .extract_if(.., |(thread, _)| *thread == id)
        .collect();
    for (_, work) in local.into_iter().filter(|(_, work)| !work.is_over()) {
        step(broke, || work.trapped(error.clone().into()));
    }
    let crash = JsData::from(error.clone());

    for work in took.iter().filter_map(|started| started.work.upgrade()) {
        step(broke, || work.starter_crashed(&crash));
    }

    let asked: Vec<_> = ASKED
        .guard()
        .extract_if(.., |_, (thread, _)| *thread == id)
        .collect();
    for (_, (_, job)) in asked {
        step(broke, || {
            if job.given.load(Ordering::Acquire) {
                return lose_at_stop(job);
            }
            if job.app.is_none() {
                return open(job);
            }
            if let Some(work) = &job.work {
                work.starter_crashed(&crash);
            }
            job.lose(Lost::Unstarted);
        });
    }

    let driven: Vec<_> = DRIVEN
        .guard()
        .extract_if(.., |_, (thread, _)| *thread == id)
        .collect();
    for (_, (_, group)) in driven {
        step(broke, || group.take_over(error.clone().into()));
    }
    if ready {
        runtime::sweep_tickets(next_id());
    }

    let seat = SEATS.guard().remove(&id);
    let Some(seat) = seat else {
        return;
    };
    let (doing, next) = {
        let mut desk = lock::lock(&seat.desk);
        desk.takes = false;
        (desk.doing.take(), desk.next.take())
    };
    if let Some(app) = seat.app() {
        step(broke, || app.forget_idle(id));
    }

    let nobody = doing.is_none();
    if let Some(lost) = doing {
        step(broke, || lost(Lost::Trapped(error.clone().into()), None));
    }
    match next {
        // This job wasn't running when the thread trapped, so it can go to another worker.
        Some(job) if ready => {
            launch(job);
            if nobody {
                print_left(error.clone().into());
            }
        }
        Some(job) => step(broke, || job.lose(Lost::NoWorker(error.clone().into()))),
        None if nobody => print_left(error.clone().into()),
        None => {}
    }
}

/// Somebody else's waker or drop can panic in each of these, and with `panic=abort` that's a trap on the page too.
/// The others still have to hear about it.
fn step(broke: &mut Vec<Panicked>, tell: impl FnOnce()) {
    if let Err(panics) = caught(tell) {
        broke.extend(panics);
    }
}

#[derive(Er)]
struct LeftBehind {
    error: JsData,
}
fn print_left(error: JsData) {
    let verdict = Verdict::from(&error);
    let report = er_new!(LeftBehind { error }).er_report();
    tell_open(
        String::new(),
        crate::AktorWhat::Task,
        None,
        (verdict, report),
    );
}

pub fn is_beside() -> bool {
    BESIDE.get()
}

impl Blocking {
    pub fn here() -> Self {
        BESIDE.set(true);
        Self(())
    }
}
impl Drop for Blocking {
    fn drop(&mut self) {
        BESIDE.set(false);
    }
}

impl StartedHere {
    fn starter_is_through(&self) -> bool {
        let starter = self.starter.as_ref();
        starter.is_some_and(|starter| starter.upgrade().is_none_or(|starter| starter.is_over()))
    }
}

impl Job {
    pub fn lose(&self, lost: Lost) {
        let parts = lock::lock(&self.parts).take();
        if let Some(Parts { run, lost: tell }) = parts {
            tell(lost, Some(run));
        }
    }
}

impl Seat {
    fn app(&self) -> Option<crate::AktorKillSwitch> {
        self.app.as_ref()?.upgrade()
    }

    fn give(&self, job: &Arc<Job>) -> bool {
        {
            let mut desk = lock::lock(&self.desk);
            if !desk.takes {
                return false;
            }

            desk.takes = false;
            desk.next = Some(job.clone());
        }

        self.sleeper.notify();
        true
    }

    pub fn dismiss(&self) {
        {
            let mut desk = lock::lock(&self.desk);
            desk.takes = false;
            desk.leave = true;
        }

        self.sleeper.notify();
    }

    pub async fn run(self: Arc<Self>) {
        let next = lock::lock(&self.desk).next.take();
        let parts = next.and_then(|job| lock::lock(&job.parts).take());
        // Somebody stopped it while the worker was loading.
        let Some(Parts { run, lost }) = parts else {
            self.rest();
            return;
        };

        lock::lock(&self.desk).doing = Some(lost);
        let finish = run().await;

        let free = self.clone();
        finish(Box::new(move |left| match left {
            LeftThere::Nothing => free.rest(),
            LeftThere::Failed | LeftThere::Broken => free.dismiss(),
        }));

        let done = lock::lock(&self.desk).doing.take();
        drop(done);
    }

    pub fn rest(self: Arc<Self>) {
        {
            let mut desk = lock::lock(&self.desk);
            if desk.leave {
                return;
            }
            desk.takes = true;
        }

        let kept = self.app().is_some_and(|app| app.keep_idle(self.clone()));
        if !kept {
            self.dismiss();
        }
    }

    pub fn withdraw(&self) {
        let next = {
            let mut desk = lock::lock(&self.desk);
            desk.takes = false;
            desk.next.take()
        };

        if let Some(app) = self.app() {
            app.forget_idle(self.id);
        }
        if let Some(job) = next {
            launch(job);
        }
    }

    pub fn next(&self) -> bool {
        // Whoever started those is done, so a crash of the next one isn't theirs.
        STARTED.guard().retain(|started| started.thread != self.id);
        forget_over(self.id);
        let mut until = AktorInstant::now().checked_add(IDLE);

        loop {
            let armed = self.sleeper.arm();
            {
                let desk = lock::lock(&self.desk);
                if desk.next.is_some() {
                    return true;
                }
                if desk.leave {
                    break;
                }
            }

            if until.is_some_and(|until| until <= AktorInstant::now()) {
                until = None;
                if self.app().is_none_or(|app| app.let_go(self.id)) {
                    break;
                }
            }
            armed.wait(until);
        }

        SEATS.guard().remove(&self.id);
        false
    }
}
