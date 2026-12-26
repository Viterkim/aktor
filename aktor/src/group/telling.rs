use super::{shutdown::bounded, *};
use crate::{
    AktorFailure, AktorWhat,
    lock::lock,
    panic::{drop_error, lines},
    report::{hears, print_late},
};
use alloc::{collections::VecDeque, vec::Vec};
use std::sync::Weak;

pub type Told = (AktorFailure, String);

#[cfg(not(target_family = "wasm"))]
pub type OnFailure = Box<dyn FnMut(Told) + Send>;
#[cfg(target_family = "wasm")]
pub type OnFailure = Box<dyn FnMut(Told)>;

#[cfg(not(target_family = "wasm"))]
type Hears = OnFailure;
#[cfg(target_family = "wasm")]
type Hears = crate::kept::Kept<OnFailure>;

pub const TIME_TO_ASK: Duration = Duration::from_secs(1);

pub trait Unheard: Send + Sync {
    fn untaken(&self) -> Option<Told>;
}

#[derive(Clone)]
pub struct Teller(Arc<Desk>);

struct Desk {
    deaf: bool,
    hears: Mutex<Option<Hears>>,
    queue: Mutex<Queue>,
    changed: watch::Sender<()>,
}

pub struct Late {
    failure: crate::RecordedFailure,
    #[cfg(aktor_dedicated)]
    unprinted: crate::report::Unprinted,
}
impl Late {
    // Make it while the group is still locked. The exit code counts the failure already, so the exit has to wait until
    // it's printed.
    pub(crate) fn new(failure: crate::RecordedFailure) -> Self {
        Self {
            failure,
            #[cfg(aktor_dedicated)]
            unprinted: crate::report::Unprinted::new(),
        }
    }

    pub fn report(self) {
        print_late("Aktor: this broke after the close", &self.failure.report());
    }
}

#[derive(Default)]
struct Queue {
    now: VecDeque<Item>,
    later: Vec<(Instant, Weak<dyn Unheard>)>,
    telling: bool,
    #[cfg(not(target_family = "wasm"))]
    awake: bool,
    closing: bool,
    over: bool,
}

struct Item {
    told: Told,
    #[cfg(aktor_dedicated)]
    _unprinted: Option<crate::report::Unprinted>,
}

enum Next {
    Tell(Item),
    Ask(Weak<dyn Unheard>),
    WaitUntil(Instant),
    Nothing,
}

impl Teller {
    fn new(on_failure: Option<OnFailure>) -> Self {
        #[cfg(target_family = "wasm")]
        let on_failure = on_failure.map(crate::kept::Kept::new);

        Self(Arc::new(Desk {
            deaf: on_failure.is_none(),
            hears: crate::lock::new(on_failure),
            queue: crate::lock::new(Queue::default()),
            changed: watch::channel(()).0,
        }))
    }

    fn is_through(&self) -> bool {
        let queue = lock(&self.0.queue);
        queue.now.is_empty() && !queue.telling
    }

    fn change(&self) {
        self.0.changed.send_replace(());
    }

    fn next(&self) -> Next {
        let mut queue = lock(&self.0.queue);
        if let Some(item) = queue.now.pop_front() {
            queue.telling = true;
            return Next::Tell(item);
        }

        let first = queue.later.iter().map(|(until, _)| *until).min();
        match first {
            Some(until) if until <= Instant::now() => {
                let index = queue.later.iter().position(|(due, _)| *due == until);
                let Some(index) = index else {
                    return Next::Nothing;
                };

                let unheard = queue.later.swap_remove(index).1;
                // The failure is off the list now and only we have it, so the close has to wait for us.
                queue.telling = true;
                Next::Ask(unheard)
            }
            Some(until) => Next::WaitUntil(until),
            None => {
                #[cfg(not(target_family = "wasm"))]
                {
                    queue.awake = false;
                }
                Next::Nothing
            }
        }
    }

    fn tell(&self, item: Item) {
        let hears = lock(&self.0.hears).take();
        let Some(hears) = hears else {
            return open_hears(item);
        };

        #[cfg(not(target_family = "wasm"))]
        let hears = {
            let mut hears = hears;
            self::hears(&mut hears, item.told);
            hears
        };
        #[cfg(target_family = "wasm")]
        {
            let mut item = Some(item);
            hears.with(|hears| {
                if let Some(item) = item.take() {
                    self::hears(hears, item.told);
                }
            });
            if let Some(item) = item {
                open_hears(item);
            }
        }

        *lock(&self.0.hears) = Some(hears);
        // The app can have closed while `on_failure` was busy, and that close couldn't drop it.
        if self.is_over() {
            self.drop_hears();
        }
    }

    fn is_over(&self) -> bool {
        lock(&self.0.queue).over
    }

    fn takes(&self, item: Item) -> Option<Item> {
        let mut queue = lock(&self.0.queue);
        if self.0.deaf || queue.over {
            return Some(item);
        }

        queue.now.push_back(item);
        None
    }

    fn drop_hears(&self) {
        let hears = lock(&self.0.hears).take();
        if let Err(panics) = drop_error(hears) {
            print_late(
                "Aktor: what your `on_failure` held panicked when it was dropped",
                &lines(&panics),
            );
        }
    }

    fn step(&self, next: Next) {
        match next {
            Next::Tell(item) => self.tell(item),
            Next::Ask(unheard) => {
                let told = unheard.upgrade().and_then(|unheard| unheard.untaken());
                if let Some(told) = told {
                    self.tell(told.into());
                }
            }
            Next::WaitUntil(_) | Next::Nothing => return,
        }

        lock(&self.0.queue).telling = false;
        self.change();
    }

    pub async fn through(&self, until: Instant) -> bool {
        let mut changed = self.0.changed.subscribe();
        loop {
            if self.is_through() {
                return true;
            }
            if bounded(until, changed.changed()).await.is_none() {
                return self.is_through();
            }
        }
    }
}

impl From<Told> for Item {
    fn from(told: Told) -> Self {
        Self {
            told,
            #[cfg(aktor_dedicated)]
            _unprinted: None,
        }
    }
}

#[cfg(not(target_family = "wasm"))]
async fn run(teller: Teller) {
    let mut changed = teller.0.changed.subscribe();
    loop {
        match teller.next() {
            Next::Nothing => return,
            Next::WaitUntil(until) => drop(bounded(until, changed.changed()).await),
            next => teller.step(next),
        }
    }
}

// On the thread that made the app, because `on_failure` can hold JS objects.
#[cfg(target_family = "wasm")]
async fn run(desk: Weak<Desk>, mut changed: watch::Receiver<()>) {
    loop {
        let Some(teller) = desk.upgrade().map(Teller) else {
            return;
        };
        if teller.is_over() {
            return;
        }

        let more = match teller.next() {
            Next::Nothing => {
                drop(teller);
                changed.changed().await.is_ok()
            }
            Next::WaitUntil(until) => {
                drop(teller);
                let changed = bounded(until, changed.changed()).await;
                changed.is_none_or(|changed| changed.is_ok())
            }
            next => {
                teller.step(next);
                true
            }
        };
        if !more {
            return;
        }
    }
}

static OPEN: Mutex<Vec<WeakKill>> = Mutex::new(Vec::new());

pub fn tell_open(told: Told) {
    open_hears(told.into());
}

pub fn forget_closed() {
    lock(&OPEN).retain(WeakKill::is_there);
}

fn open_hears(mut item: Item) {
    // We can end up with the last handle of an app, and dropping that runs the user's code. So never under the lock.
    let apps: Vec<_> = {
        let open = lock(&OPEN);
        open.iter().filter_map(WeakKill::upgrade).collect()
    };

    for app in &apps {
        item = match app.takes(item) {
            Some(back) => back,
            None => return,
        };
    }
    print_late("Aktor: this broke and no app is open", &item.told.1);
}

impl AktorKillSwitch {
    pub fn hears(&self, on_failure: Option<OnFailure>) {
        let teller = Teller::new(on_failure);
        let teller = self.control.teller.get_or_init(|| teller);
        if !teller.0.deaf {
            lock(&OPEN).push(self.downgrade());
        }

        #[cfg(target_family = "wasm")]
        wasm_bindgen_futures::spawn_local(run(
            Arc::downgrade(&teller.0),
            teller.0.changed.subscribe(),
        ));
    }

    pub fn tell(&self, told: Told) {
        self.tell_item(told.into());
    }

    pub fn tell_late(&self, late: Late) {
        self.tell_item(Item {
            told: late.failure.told(),
            #[cfg(aktor_dedicated)]
            _unprinted: Some(late.unprinted),
        });
    }

    fn tell_item(&self, item: Item) {
        if let Some(item) = self.app().takes(item) {
            open_hears(item);
        }
    }

    fn takes(&self, item: Item) -> Option<Item> {
        let Some(teller) = self.control.teller.get() else {
            return Some(item);
        };

        let back = teller.takes(item);
        if back.is_none() {
            self.wake_teller(teller);
        }
        back
    }

    pub fn tell_unless_asked(&self, unheard: Weak<dyn Unheard>) {
        let app = self.app();
        if let Some(teller) = app.control.teller.get() {
            let waits = {
                let mut queue = lock(&teller.0.queue);
                if !queue.closing {
                    let until = shutdown_deadline(Instant::now(), TIME_TO_ASK);
                    queue.later.push((until, unheard.clone()));
                }
                !queue.closing
            };
            if waits {
                return app.wake_teller(teller);
            }
        }

        let told = unheard.upgrade().and_then(|unheard| unheard.untaken());
        if let Some(told) = told {
            app.tell(told);
        }
    }

    fn wake_teller(&self, teller: &Teller) {
        #[cfg(not(target_family = "wasm"))]
        {
            let awake = core::mem::replace(&mut lock(&teller.0.queue).awake, true);
            if !awake {
                let source = crate::AktorFailureSource::GroupDriver;
                let told = super::observer::dispatch(self, source, Box::pin(run(teller.clone())));
                if let Some(told) = told {
                    crate::executor::aktor_block_on(told);
                }
            }
        }
        teller.change();
    }

    #[cfg(aktor_dedicated)]
    pub async fn told_before(&self, until: Instant) {
        if let Some(teller) = self.control.teller.get() {
            teller.through(until).await;
        }
    }

    pub async fn told_everything(&self) -> bool {
        let Some(teller) = self.control.teller.get() else {
            return true;
        };

        let later = {
            let mut queue = lock(&teller.0.queue);
            queue.closing = true;
            core::mem::take(&mut queue.later)
        };
        for (_, unheard) in later {
            let told = unheard.upgrade().and_then(|unheard| unheard.untaken());
            if let Some(told) = told {
                self.tell(told);
            }
        }

        let grace = crate::report::callback_time(self.control.grace);
        let until = shutdown_deadline(Instant::now(), grace);
        if !teller.is_through() {
            let after = crate::report::after_ends(self.control.grace);
            self.push_deadline(shutdown_deadline(until, after));
        }
        teller.through(until).await
    }

    pub fn lets_go(&self) {
        let Some(teller) = self.control.teller.get() else {
            return;
        };

        let (now, later) = {
            let mut queue = lock(&teller.0.queue);
            queue.closing = true;
            queue.over = true;
            (
                core::mem::take(&mut queue.now),
                core::mem::take(&mut queue.later),
            )
        };
        #[cfg(target_family = "wasm")]
        teller.change();

        for item in now {
            open_hears(item);
        }
        for (_, unheard) in later {
            let told = unheard.upgrade().and_then(|unheard| unheard.untaken());
            if let Some(told) = told {
                tell_open(told);
            }
        }

        // Dropping `on_failure` runs the user's code and the close waits for it, so push the deadline first.
        if !teller.0.deaf {
            let window = crate::report::callback_window(self.control.grace);
            self.push_deadline(shutdown_deadline(Instant::now(), window));
        }
        teller.drop_hears();
    }
}

#[derive(Default)]
pub struct ClosedRunner {
    told: Mutex<Option<Told>>,
    asked: portable_atomic::AtomicUsize,
    dropped: AtomicBool,
}

impl Unheard for Control {
    fn untaken(&self) -> Option<Told> {
        match self.closed_runner.asked.load(Ordering::Acquire) {
            0 => lock(&self.closed_runner.told).take(),
            _ => None,
        }
    }
}

pub struct Asks(AktorKillSwitch);
impl Asks {
    pub fn new(runner: &AktorKillSwitch) -> Self {
        let asked = &runner.control.closed_runner.asked;
        asked.fetch_add(1, Ordering::AcqRel);
        Self(runner.clone())
    }

    pub fn heard(&self) {
        drop(lock(&self.0.control.closed_runner.told).take());
    }
}
impl Drop for Asks {
    fn drop(&mut self) {
        let closed = &self.0.control.closed_runner;
        closed.asked.fetch_sub(1, Ordering::AcqRel);
        self.0.closed_runner_waits();
    }
}

impl AktorKillSwitch {
    pub fn closed_to_app(&self, report: CloseRecord) {
        let (name, verdict) = report.first_broke();
        let Err((_, report)) = report.into_closed() else {
            return;
        };
        let line = self.control.lock().report.started_line();
        let failure = AktorFailure::new(name, AktorWhat::Runner, line, verdict);

        *lock(&self.control.closed_runner.told) = Some((failure, report));
        self.closed_runner_waits();
    }

    pub fn runner_dropped(&self) {
        let closed = &self.control.closed_runner;
        closed.dropped.store(true, Ordering::Release);
        self.closed_runner_waits();
    }

    fn closed_runner_waits(&self) {
        let closed = &self.control.closed_runner;
        if lock(&closed.told).is_none() {
            return;
        }

        if closed.dropped.load(Ordering::Acquire) {
            let told = self.control.untaken();
            if let Some(told) = told {
                self.tell(told);
            }
            return;
        }
        let unheard = self.control.unheard();
        self.tell_unless_asked(Arc::downgrade(&unheard));
    }
}

shows! {
    [] Late;
}
