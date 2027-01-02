use super::{shutdown::wait_until, *};
use crate::{
    AktorFailure, AktorWhat,
    lock::lock,
    panic::{drop_error, lines},
    report::{call_on_failure, print_late},
};
use alloc::{collections::VecDeque, vec::Vec};
use er::ErSrcLocation;
#[cfg(target_family = "wasm")]
use std::sync::Weak;

pub type FailureReport = (AktorFailure, String);

#[cfg(not(target_family = "wasm"))]
pub type OnFailure = Box<dyn FnMut(FailureReport) + Send>;
#[cfg(target_family = "wasm")]
pub type OnFailure = Box<dyn FnMut(FailureReport)>;

#[cfg(not(target_family = "wasm"))]
type Callback = OnFailure;
#[cfg(target_family = "wasm")]
type Callback = crate::kept::Kept<OnFailure>;

pub struct FailureQueue {
    enabled: bool,
    callback: Mutex<Option<Callback>>,
    queue: Mutex<Queue>,
    changed: watch::Sender<()>,
}

pub struct Late {
    failure: crate::RecordedFailure,
    #[cfg(aktor_dedicated)]
    unprinted: crate::report::Unprinted,
}
impl Late {
    // Hold the group lock here or the process could exit with code 1 before we queue the report.
    pub(crate) fn new(failure: crate::RecordedFailure) -> Self {
        Self {
            failure,
            #[cfg(aktor_dedicated)]
            unprinted: crate::report::Unprinted::new(),
        }
    }

    pub fn report(self) {
        print_late("Aktor: failure after shutdown", &self.failure.report());
    }
}

#[derive(Default)]
struct Queue {
    pending: VecDeque<Notification>,
    in_callback: bool,
    #[cfg(not(target_family = "wasm"))]
    worker_running: bool,
    closed: bool,
}

struct Notification {
    report: FailureReport,
    app: Option<ErSrcLocation>,
    #[cfg(aktor_dedicated)]
    _unprinted: Option<crate::report::Unprinted>,
}
impl From<FailureReport> for Notification {
    fn from(report: FailureReport) -> Self {
        Self {
            report,
            app: None,
            #[cfg(aktor_dedicated)]
            _unprinted: None,
        }
    }
}

impl FailureQueue {
    fn new(on_failure: Option<OnFailure>) -> Self {
        #[cfg(target_family = "wasm")]
        let on_failure = on_failure.map(crate::kept::Kept::new);

        Self {
            enabled: on_failure.is_some(),
            callback: Mutex::new(on_failure),
            queue: Mutex::new(Queue::default()),
            changed: watch::channel(()).0,
        }
    }

    fn is_idle(&self) -> bool {
        let queue = lock(&self.queue);
        queue.pending.is_empty() && !queue.in_callback
    }

    pub(super) fn in_callback(&self) -> bool {
        lock(&self.queue).in_callback
    }

    fn next(&self) -> Option<Notification> {
        let mut queue = lock(&self.queue);
        let item = queue.pending.pop_front();
        queue.in_callback = item.is_some();
        #[cfg(not(target_family = "wasm"))]
        if item.is_none() {
            queue.worker_running = false;
        }
        item
    }

    fn deliver(&self, item: Notification) {
        let callback = lock(&self.callback).take();
        let Some(callback) = callback else {
            return try_open_apps(item);
        };

        #[cfg(not(target_family = "wasm"))]
        let callback = {
            let mut callback = callback;
            call_on_failure(&mut callback, item.report);
            callback
        };
        #[cfg(target_family = "wasm")]
        {
            let mut item = Some(item);
            callback.with(|callback| {
                if let Some(item) = item.take() {
                    call_on_failure(callback, item.report);
                }
            });
            if let Some(item) = item {
                try_open_apps(item);
            }
        }

        *lock(&self.callback) = Some(callback);
        if lock(&self.queue).closed {
            self.drop_callback();
        }
    }

    fn enqueue(&self, item: Notification) -> Option<Notification> {
        let mut queue = lock(&self.queue);
        if !self.enabled || queue.closed {
            return Some(item);
        }

        queue.pending.push_back(item);
        None
    }

    fn drop_callback(&self) {
        let callback = lock(&self.callback).take();
        if let Err(panics) = drop_error(callback) {
            print_late(
                "Aktor: panic while dropping a value captured by `on_failure`",
                &lines(&panics),
            );
        }
    }

    fn dispatch(&self, item: Notification) {
        self.deliver(item);

        lock(&self.queue).in_callback = false;
        self.changed.send_replace(());
    }

    pub async fn flush(&self, deadline: Option<Instant>) -> bool {
        let mut changed = self.changed.subscribe();
        while !self.is_idle() {
            if wait_until(deadline, changed.changed()).await.is_none() {
                return self.is_idle();
            }
        }
        true
    }

    #[cfg(not(target_family = "wasm"))]
    fn start_worker(self: &Arc<Self>) {
        if core::mem::replace(&mut lock(&self.queue).worker_running, true) {
            return;
        }

        let source = crate::AktorFailureSource::GroupDriver;
        let worker = Box::pin(run(self.clone()));
        if let Some((failure, worker)) = super::observer::dispatch_callback(source, worker) {
            let verdict = failure.verdict();
            let report = crate::report::text(failure.tree.er_snapshot());
            let failure = AktorFailure::new(String::new(), AktorWhat::App, None, verdict);

            if let Some(item) = self.enqueue((failure, report).into()) {
                try_open_apps(item);
            }
            crate::executor::aktor_block_on(worker);
        }
    }
}

#[cfg(not(target_family = "wasm"))]
async fn run(failures: Arc<FailureQueue>) {
    while let Some(item) = failures.next() {
        failures.dispatch(item);
    }
}

#[cfg(target_family = "wasm")]
async fn run(queue: Weak<FailureQueue>, mut changed: watch::Receiver<()>) {
    while let Some(failures) = queue.upgrade() {
        if lock(&failures.queue).closed {
            return;
        }

        if let Some(item) = failures.next() {
            failures.dispatch(item);
            continue;
        }

        drop(failures);
        if changed.changed().await.is_err() {
            return;
        }
    }
}

static OPEN: Mutex<Vec<WeakKill>> = Mutex::new(Vec::new());

pub fn forget_closed() {
    lock(&OPEN).retain(WeakKill::is_alive);
}

pub fn report_to_open_app(report: FailureReport, app: Option<ErSrcLocation>) {
    try_open_apps(Notification {
        app,
        ..report.into()
    });
}

fn try_open_apps(mut item: Notification) {
    if let Some(line) = item.app.take() {
        let from = alloc::format!("\nThe app started at {line} has already closed.");
        item.report.1.push_str(&from);
    }

    // Drop the app handles outside the lock. The last one can run user code.
    let apps: Vec<_> = lock(&OPEN).iter().filter_map(WeakKill::upgrade).collect();

    for app in &apps {
        item = match app.enqueue_failure(item) {
            Some(rejected) => rejected,
            None => return,
        };
    }
    print_late(
        "Aktor: no open app accepted the failure report",
        &item.report.1,
    );
}

impl AktorKillSwitch {
    pub fn set_on_failure(&self, on_failure: Option<OnFailure>) {
        let failures = Arc::new(FailureQueue::new(on_failure));
        let failures = self.control.failures.get_or_init(|| failures);
        if failures.enabled {
            lock(&OPEN).push(self.downgrade());
        }

        #[cfg(target_family = "wasm")]
        wasm_bindgen_futures::spawn_local(run(
            Arc::downgrade(failures),
            failures.changed.subscribe(),
        ));
    }

    pub fn report_failure(&self, report: FailureReport) {
        self.notify_failure(report.into());
    }

    pub fn report_late_failure(&self, late: Late) {
        self.notify_failure(Notification {
            report: late.failure.notification(),
            app: None,
            #[cfg(aktor_dedicated)]
            _unprinted: Some(late.unprinted),
        });
    }

    fn notify_failure(&self, mut item: Notification) {
        let app = self.app();
        item.app = app.started_line();

        if let Some(item) = app.enqueue_failure(item) {
            try_open_apps(item);
        }
    }

    fn enqueue_failure(&self, item: Notification) -> Option<Notification> {
        let Some(failures) = self.control.failures.get() else {
            return Some(item);
        };

        if let Some(rejected) = failures.enqueue(item) {
            return Some(rejected);
        }

        #[cfg(not(target_family = "wasm"))]
        failures.start_worker();
        failures.changed.send_replace(());
        None
    }

    pub async fn flush_failures(&self) -> bool {
        let Some(failures) = self.control.failures.get() else {
            return true;
        };

        let deadline = self
            .grace()
            .map(|grace| shutdown_deadline(Instant::now(), crate::report::callback_time(grace)));
        failures.flush(deadline).await
    }

    #[cfg(aktor_browser_threads)]
    pub fn abandon_failure_callback(&self) {
        if let Some(failures) = self.control.failures.get() {
            lock(&failures.queue).in_callback = false;
        }
        self.close_failure_queue();
    }

    pub fn close_failure_queue(&self) {
        let Some(failures) = self.control.failures.get() else {
            return;
        };

        let pending = {
            let mut queue = lock(&failures.queue);
            queue.closed = true;
            core::mem::take(&mut queue.pending)
        };
        #[cfg(target_family = "wasm")]
        failures.changed.send_replace(());

        for item in pending {
            try_open_apps(item);
        }

        failures.drop_callback();
    }
}

#[derive(Default)]
pub struct RunnerReport {
    reserved: bool,
    waiters: usize,
    failure: Option<FailureReport>,
}

pub struct RunnerWaiter(AktorKillSwitch);
impl RunnerWaiter {
    pub fn new(runner: &AktorKillSwitch) -> Option<Self> {
        let mut state = runner.control.lock();
        if !state.runner_report.reserved {
            return None;
        }

        state.runner_report.waiters += 1;
        Some(Self(runner.clone()))
    }

    pub fn mark_received(&self) {
        self.0.take_runner_report();
    }
}
impl Drop for RunnerWaiter {
    fn drop(&mut self) {
        self.0.update_runner_report(|report| report.waiters -= 1);
    }
}

impl AktorKillSwitch {
    /// Returns whether somebody had already reserved it.
    pub fn reserve_runner_report(&self) -> bool {
        core::mem::replace(&mut self.control.lock().runner_report.reserved, true)
    }

    pub fn take_runner_report(&self) {
        let failure = self.control.lock().runner_report.failure.take();
        drop(failure);
    }

    pub fn report_runner_close(&self, report: CloseRecord) {
        let (name, verdict) = report.first_failure();
        let Err((_, report)) = report.into_closed() else {
            return;
        };

        let (line, what) = {
            let state = self.control.lock();
            let what = if state.joins_owner() {
                AktorWhat::Actor
            } else {
                AktorWhat::Runner
            };
            (state.report.started_line(), what)
        };
        let failure = AktorFailure::new(name, what, line, verdict);
        self.update_runner_report(|runner| runner.failure = Some((failure, report)));
    }

    pub fn runner_dropped(&self) {
        self.update_runner_report(|report| report.reserved = false);
    }

    fn update_runner_report(&self, change: impl FnOnce(&mut RunnerReport)) {
        let failure = {
            let mut state = self.control.lock();
            let runner = &mut state.runner_report;
            change(runner);
            if runner.reserved || runner.waiters > 0 {
                return;
            }
            runner.failure.take()
        };

        if let Some(report) = failure {
            self.report_failure(report);
        }
    }
}

shows! {
    [] Late;
}
