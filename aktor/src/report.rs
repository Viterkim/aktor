#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
use crate::below;
#[cfg(any(aktor_shared_group, feature = "local"))]
use crate::{
    AktorFailureSource, AktorHow, AktorPlace, AktorSetupError, RecordedFailure, Uncounted,
};
#[cfg(any(aktor_shared_group, feature = "local"))]
use alloc::{string::String, vec::Vec};
#[cfg(any(aktor_shared_group, feature = "local"))]
use er::*;

#[cfg(any(aktor_shared_group, feature = "local"))]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorStartReason {
    Init,
    Stopping,
    NotStarted,
    NoRuntime,
    DriverFailed,
    SpawnFailed,
    OwnerGone,
    WorkerHandshake,
    InvalidSetup(AktorSetupError),
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub struct AktorFailureInput {
    pub(crate) tree: ErTree<AktorFailureSource<()>>,
    pub uncounted: Option<Uncounted>,
    pub known: Option<alloc::boxed::Box<Verdict>>,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
shows! {
    [] AktorFailureInput;
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panicked {
    pub text: String,
    pub at: Option<AktorPlace>,
}

#[cfg(all(feature = "local", not(feature = "std")))]
pub type Panicked = core::convert::Infallible;

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub how: AktorHow,
    pub panicked: bool,
    pub at: Option<AktorPlace>,
}

#[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
pub use pushes::Looked;
#[cfg(all(
    feature = "local",
    any(
        feature = "embassy",
        aktor_shared_group,
        all(feature = "std", not(target_family = "wasm"))
    )
))]
pub use pushes::now;
#[cfg(feature = "local")]
pub use pushes::{Judged, TICKS};
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub use pushes::{PushWatch, Stuck, piled_up};

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
mod pushes {
    use crate::AktorOperation;
    use core::time::Duration;
    use er::*;
    #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
    use portable_atomic::{AtomicBool, Ordering};

    #[cfg(aktor_browser)]
    use crate::group::Instant;
    #[cfg(all(
        feature = "embassy",
        not(aktor_browser),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    use embassy_time::Instant;
    #[cfg(all(feature = "std", not(target_family = "wasm")))]
    use std::time::Instant;
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    type Instant = alloc::boxed::Box<dyn Fn() -> bool>;

    #[cfg(feature = "local")]
    pub const TICKS: u32 = 64;

    #[derive(Clone, Copy, Er)]
    pub struct Stuck {
        waiting: usize,
        running: Option<AktorOperation>,
        no_progress_for_at_least: Duration,
    }

    // A smaller capacity means callers wait sooner. It shouldn't make a slow actor count as stuck.
    pub fn piled_up(waiting: usize, capacity: usize) -> bool {
        waiting > capacity.max(64)
    }

    #[cfg(all(
        feature = "local",
        any(
            feature = "embassy",
            aktor_shared_group,
            all(feature = "std", not(target_family = "wasm"))
        )
    ))]
    pub fn now() -> Instant {
        Instant::now()
    }

    /// We let go of the queue to read the clock. `done` is how many calls were done before that, another one can finish
    /// in between.
    #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
    pub struct Looked {
        pub now: Instant,
        pub done: u32,
    }
    #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
    impl Looked {
        /// Call this before you lock the queue. The clock can trap on a browser's sound thread.
        pub fn now(done: u32) -> Self {
            Self {
                now: Instant::now(),
                done,
            }
        }
    }

    #[derive(Default)]
    pub struct PushWatch {
        pub running: Option<AktorOperation>,
        #[cfg(any(aktor_dedicated, aktor_browser_local))]
        since: Option<Instant>,
        #[cfg(any(aktor_dedicated, aktor_browser_local))]
        lost: Duration,
        #[cfg(feature = "local")]
        ticks: Ticks,
        done: u32,
    }

    /// While pushes pile up the actor ticks by itself, and a blocked thread doesn't get to that. An Embassy timer
    /// panics on a waker that isn't Embassy's, so there we can't see when somebody woke it.
    #[cfg(feature = "local")]
    #[derive(Default)]
    struct Ticks {
        asked: bool,
        count: u32,
        turned: bool,
        held: Option<Instant>,
    }

    #[cfg(all(
        feature = "local",
        any(
            feature = "embassy",
            aktor_shared_group,
            all(feature = "std", not(target_family = "wasm"))
        )
    ))]
    type Now<'a> = &'a Instant;
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    type Now<'a> = &'a crate::local::StopSignal;

    #[cfg(all(
        feature = "local",
        any(
            feature = "embassy",
            aktor_shared_group,
            all(feature = "std", not(target_family = "wasm"))
        )
    ))]
    fn held_since(now: Now<'_>, _: Duration) -> Instant {
        *now
    }
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    fn held_since(group: Now<'_>, grace: Duration) -> Instant {
        group.past_grace(grace)
    }

    #[cfg(all(
        feature = "local",
        any(
            feature = "embassy",
            aktor_shared_group,
            all(feature = "std", not(target_family = "wasm"))
        )
    ))]
    fn held_too_long(since: &Instant, now: Now<'_>, grace: Duration) -> bool {
        let held = now.saturating_duration_since(*since);
        #[cfg(all(
            feature = "embassy",
            not(aktor_browser),
            any(not(feature = "std"), target_family = "wasm")
        ))]
        let held = Duration::from(held);
        held > grace
    }
    #[cfg(all(
        not(feature = "embassy"),
        not(aktor_shared_group),
        any(not(feature = "std"), target_family = "wasm")
    ))]
    fn held_too_long(over: &Instant, _: Now<'_>, _: Duration) -> bool {
        over()
    }

    #[cfg(feature = "local")]
    pub enum Judged {
        Fine,
        Ask,
        Stuck(Stuck),
    }

    impl PushWatch {
        pub fn finished(&mut self) {
            #[cfg(any(aktor_dedicated, aktor_browser_local))]
            {
                self.since = None;
            }
            self.running = None;
            self.done = self.done.wrapping_add(1);
            #[cfg(feature = "local")]
            if self.ticks.asked {
                self.ticks = Ticks::default();
            }
        }

        #[cfg(any(aktor_threads, feature = "bevy"))]
        pub fn is_counting(&self) -> bool {
            self.since.is_some()
        }

        #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
        pub fn refresh(&mut self, completed: &AtomicBool) {
            // The queue lock keeps the next call from starting between this load and store.
            if completed.load(Ordering::Acquire) {
                self.finished();
                completed.store(false, Ordering::Relaxed);
            }
        }

        #[cfg(any(aktor_threads, feature = "bevy", aktor_cross_core))]
        pub fn done(&mut self, completed: &AtomicBool) -> u32 {
            self.refresh(completed);
            self.done
        }

        #[cfg(any(aktor_dedicated, aktor_browser_local))]
        pub fn pushed_at(
            &mut self,
            waiting: usize,
            grace: Duration,
            now: Instant,
            lost: Duration,
        ) -> Option<Stuck> {
            if self.since.is_none() {
                self.lost = lost;
            }
            let since = self.since.get_or_insert(now);
            let elapsed = now.saturating_duration_since(*since);
            let own = elapsed.saturating_sub(lost.saturating_sub(self.lost));

            (own > grace).then_some(Stuck {
                waiting,
                running: self.running,
                no_progress_for_at_least: own,
            })
        }

        #[cfg(all(feature = "local", any(aktor_dedicated, aktor_browser_local)))]
        pub fn pushed_with(
            &mut self,
            waiting: usize,
            grace: Duration,
            turns: &crate::group::turns::Turns,
        ) -> (Option<Stuck>, Option<crate::group::turns::Poke>) {
            let now = Instant::now();
            let poke = turns.ask(crate::group::turns::Asks::PushesPileUp, now);

            (self.pushed_at(waiting, grace, now, turns.lost(now)), poke)
        }

        #[cfg(feature = "local")]
        pub fn pushed(
            &mut self,
            waiting: usize,
            grace: Duration,
            now: Now<'_>,
            is_polling: bool,
        ) -> Judged {
            if !self.ticks.asked {
                self.ticks = Ticks {
                    asked: true,
                    held: is_polling.then(|| held_since(now, grace)),
                    ..Ticks::default()
                };
                return Judged::Ask;
            }

            let turned = core::mem::take(&mut self.ticks.turned);
            let hangs = match &self.ticks.held {
                Some(since) if is_polling && !turned => held_too_long(since, now, grace),
                Some(_) | None => {
                    self.ticks.held = is_polling.then(|| held_since(now, grace));
                    false
                }
            };
            if !hangs && self.ticks() && !grace.is_zero() {
                return Judged::Fine;
            }

            Judged::Stuck(Stuck {
                waiting,
                running: self.running,
                no_progress_for_at_least: grace,
            })
        }

        #[cfg(feature = "local")]
        pub fn ticks(&self) -> bool {
            self.ticks.asked && self.ticks.count < TICKS
        }

        #[cfg(feature = "local")]
        pub fn turns(&mut self) -> bool {
            self.ticks.turned = self.ticks.asked;
            self.ticks()
        }

        #[cfg(feature = "local")]
        pub fn ticked(&mut self) -> bool {
            self.ticks.count += 1;
            self.ticks()
        }

        #[cfg(aktor_browser_workers)]
        pub fn call(&self) -> u32 {
            self.done
        }
    }
}

#[cfg(aktor_shared_group)]
pub use calls::LateCalls;
#[cfg(aktor_worker_server)]
pub use calls::print;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn hears(
    on_failure: impl FnOnce((crate::AktorFailure, String)),
    told: (crate::AktorFailure, String),
) {
    #[cfg(feature = "std")]
    {
        let lost = told.1.clone();
        if let Err(panics) = crate::panic::caught(|| on_failure(told)) {
            let said = alloc::format!(
                "{}\nIt was told this:\n{lost}",
                crate::panic::lines(&panics)
            );
            print_late("Aktor: your `on_failure` panicked", &said);
        }
    }
    #[cfg(not(feature = "std"))]
    on_failure(told);
}

#[cfg(feature = "local")]
pub fn late_call(
    tell: fn((crate::AktorFailure, String)),
    name: &str,
    operation: crate::AktorOperation,
) {
    let report = alloc::format!(
        "{name} is closed. {} was called at {} and cannot reply",
        operation.name,
        operation.caller
    );
    let what = crate::AktorWhat::CallAfterClose;
    let failure = crate::AktorFailure::new(
        name.into(),
        what,
        Some(operation.caller),
        AktorHow::NeverRan.into(),
    );

    hears(tell, (failure, report));
}

#[cfg(aktor_shared_group)]
mod calls {
    #[cfg(aktor_browser)]
    use crate::group::Instant;
    use crate::group::telling::Told;
    use crate::{
        AktorOperation,
        lock::{Mutex, lock},
    };
    use core::panic::Location;
    use std::collections::BTreeSet;
    #[cfg(not(aktor_browser))]
    use std::time::Instant;

    #[derive(Default)]
    struct State {
        closed: Option<Instant>,
        warned: BTreeSet<&'static Location<'static>>,
    }

    #[derive(Default)]
    pub struct LateCalls(Mutex<State>);
    impl LateCalls {
        pub fn finish(&self) {
            let now = Instant::now();
            lock(&self.0).closed.get_or_insert(now);
        }

        pub fn first(&self, name: &str, operation: AktorOperation) -> Option<Told> {
            let closed = lock(&self.0).closed?;
            self.first_since(closed, name, operation)
        }

        pub fn first_since(
            &self,
            closed: Instant,
            name: &str,
            operation: AktorOperation,
        ) -> Option<Told> {
            let caller = operation.caller;
            if !lock(&self.0).warned.insert(caller) {
                return None;
            }

            let seconds = Instant::now().saturating_duration_since(closed).as_secs();
            let report = format!(
                "{name} is closed. {} was called {seconds} s after that and cannot reply ({}:{})",
                function(operation),
                caller.file(),
                caller.line()
            );
            let what = crate::AktorWhat::CallAfterClose;
            let never_ran = crate::AktorHow::NeverRan.into();
            let failure = crate::AktorFailure::new(name.into(), what, Some(caller), never_ran);

            Some((failure, report))
        }
    }

    fn function(operation: AktorOperation) -> &'static str {
        operation
            .name
            .rsplit_once("::")
            .map_or(operation.name, |(_, name)| name)
    }

    #[cfg(aktor_worker_server)]
    pub fn print(message: &str) {
        #[cfg(not(aktor_browser))]
        {
            use std::io::Write;
            drop(writeln!(std::io::stderr(), "{message}"));
        }
        #[cfg(aktor_browser)]
        console_warn(message);
    }

    #[cfg(aktor_browser)]
    #[wasm_bindgen::prelude::wasm_bindgen]
    extern "C" {
        #[wasm_bindgen(js_namespace = console, js_name = warn)]
        fn console_warn(message: &str);
    }
}

#[cfg(aktor_dedicated)]
mod late {
    use crate::lock::Mutex;
    use er::*;
    use parking_lot::Condvar;
    use std::{
        collections::VecDeque,
        io::{self, Write},
        sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::{Duration, Instant},
    };

    const MAX_QUEUED: usize = 64;
    pub const LAST_WORDS: Duration = Duration::from_millis(100);
    pub const LAST_WORDS_LIMIT: Duration = Duration::from_secs(1);

    static LATE: Mutex<Late> = Mutex::new(Late::new());
    static QUEUED: Condvar = Condvar::new();
    static UNPRINTED: AtomicUsize = AtomicUsize::new(0);

    /// The exit waits until these are dropped.
    pub struct Unprinted(());
    impl Unprinted {
        pub fn new() -> Self {
            UNPRINTED.fetch_add(1, Ordering::AcqRel);
            Self(())
        }
    }
    impl Drop for Unprinted {
        fn drop(&mut self) {
            UNPRINTED.fetch_sub(1, Ordering::AcqRel);
        }
    }

    pub struct LateFailure {
        render: Box<dyn FnOnce() -> String + Send>,
        unprinted: Unprinted,
    }
    impl LateFailure {
        pub fn text(render: impl FnOnce() -> String + Send + 'static) -> Self {
            Self {
                render: Box::new(render),
                unprinted: Unprinted::new(),
            }
        }

        pub fn queue(self) -> bool {
            let writing = LATE.lock().add(self, || {
                crate::impls::spawn_thread("aktor late reports", Box::new(write))
            });

            if writing {
                QUEUED.notify_one();
            }
            writing
        }

        pub fn print(self) {
            LATE.lock().queue.push_back(self);
            print_queued();
        }
    }

    #[derive(Er)]
    struct LateWriterErr;

    struct Late {
        writing: bool,
        queue: VecDeque<LateFailure>,
        dropped: usize,
        unstarted: Option<ErTree<LateWriterErr>>,
    }
    impl Late {
        const fn new() -> Self {
            Self {
                writing: false,
                queue: VecDeque::new(),
                dropped: 0,
                unstarted: None,
            }
        }

        fn add(&mut self, failure: LateFailure, start: impl FnOnce() -> io::Result<()>) -> bool {
            if self.queue.len() < MAX_QUEUED {
                self.queue.push_back(failure);
            } else {
                self.dropped += 1;
            }

            if !self.writing {
                match start() {
                    Ok(()) => self.writing = true,
                    Err(error) => self.unstarted = Some(er_new!(LateWriterErr, error)),
                }
            }
            self.writing
        }

        fn take(&mut self) -> Self {
            Self {
                writing: self.writing,
                queue: core::mem::take(&mut self.queue),
                dropped: core::mem::take(&mut self.dropped),
                unstarted: self.unstarted.take(),
            }
        }

        fn print(self, mut output: impl Write) {
            if self.queue.is_empty() && self.dropped == 0 && self.unstarted.is_none() {
                return;
            }

            let mut lines = Vec::new();

            if let Some(error) = &self.unstarted {
                lines.push(super::text(error.er_snapshot()));
            }
            if self.dropped != 0 {
                lines.push(format!(
                    "Aktor dropped {}",
                    count(self.dropped, "late failure report")
                ));
            }
            let (reports, unprinted): (Vec<_>, Vec<_>) = self
                .queue
                .into_iter()
                .map(|failure| ((failure.render)(), failure.unprinted))
                .unzip();
            lines.extend(reports);

            // In one piece, `last_words` doesn't take the stderr lock and somebody else can be printing.
            lines.push(String::new());
            drop(output.write_all(lines.join("\n").as_bytes()));
            drop(unprinted);
        }
    }

    fn count(number: usize, what: &str) -> String {
        let plural = if number == 1 { "" } else { "s" };
        format!("{number} {what}{plural}")
    }

    // Lock stderr before you take the queue. Somebody can hold stderr forever, and `last_words` only finds what's
    // still in the queue.
    fn print_queued() {
        let stderr = io::stderr().lock();
        let late = LATE.lock().take();
        late.print(stderr);
    }

    fn write() {
        loop {
            {
                let mut late = LATE.lock();
                while late.queue.is_empty() {
                    QUEUED.wait(&mut late);
                }
            }

            print_queued();
        }
    }

    pub fn waiting() -> bool {
        UNPRINTED.load(Ordering::Acquire) != 0
    }

    pub async fn flush(until: Instant) {
        while waiting() && Instant::now() < until {
            crate::group::shutdown::timer(Duration::from_millis(1)).await;
        }
    }

    // Never print on the thread that calls this. A full pipe would keep the process alive.
    pub fn last_words() -> bool {
        if !waiting() {
            return true;
        }

        let until = Instant::now() + LAST_WORDS;
        let (done, said) = mpsc::channel();
        let speaking = crate::impls::spawn_thread(
            "aktor last words",
            Box::new(move || {
                let _ = done.send(speak(until, past_the_lock()));
            }),
        );

        match speaking {
            Ok(()) => said.recv_timeout(LAST_WORDS_LIMIT).unwrap_or(false),
            // A full pipe can hang us here, but without a thread nobody would hear anything at all.
            Err(_) => speak(until, past_the_lock()),
        }
    }

    fn speak(until: Instant, mut output: impl Write) -> bool {
        loop {
            let late = LATE.lock().take();
            late.print(&mut output);

            let left = UNPRINTED.load(Ordering::Acquire);
            if left == 0 {
                return true;
            }
            if Instant::now() >= until {
                let left = count(left, "late failure");
                drop(output.write_all(
                    format!("Aktor couldn't print {left} before the process ended\n").as_bytes(),
                ));
                return false;
            }

            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn past_the_lock() -> Box<dyn Write> {
        #[cfg(unix)]
        let own = std::os::fd::AsFd::as_fd(&io::stderr()).try_clone_to_owned();
        #[cfg(windows)]
        let own = std::os::windows::io::AsHandle::as_handle(&io::stderr()).try_clone_to_owned();

        #[cfg(any(unix, windows))]
        if let Ok(own) = own {
            return Box::new(std::fs::File::from(own));
        }
        Box::new(io::stderr())
    }

    #[cfg(test)]
    #[test]
    fn report_recovers() {
        let mut late = Late::new();

        let writing = late.add(LateFailure::text(|| "broke late".into()), || {
            Err(io::Error::other("spawn failed"))
        });
        assert!(!writing);
        late.add(LateFailure::text(|| "broke late".into()), || Ok(()));
        late.add(LateFailure::text(|| "broke late".into()), || {
            panic!("already running")
        });

        let mut output = Vec::new();
        late.print(&mut output);
        let text = String::from_utf8(output).unwrap();
        assert_eq!(text.matches("broke late").count(), 3, "{text}");
        assert!(text.contains("spawn failed"), "{text}");
    }
}

#[cfg(all(any(aktor_cross_core, feature = "local"), feature = "std"))]
pub fn report_late_panic(
    owner: Option<&(String, crate::AktorExecution)>,
    phase: crate::AktorPhase,
    payload: &Box<dyn core::any::Any + Send>,
) {
    let panic = crate::panic::panics_in(payload);
    let verdict = Verdict::panicked(&panic);
    let report = match owner {
        Some((name, kind)) => {
            let source = AktorFailureSource::Actor {
                id: (),
                name: name.clone(),
                kind: *kind,
                phase,
            };
            text(er_new!(source, panic).er_snapshot())
        }
        None => text(er_new!(phase, panic).er_snapshot()),
    };

    let name = owner.map(|(name, _)| name.clone()).unwrap_or_default();
    tell_open(name, crate::AktorWhat::Actor, None, (verdict, report));
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
pub fn tell_open(
    name: String,
    what: crate::AktorWhat,
    line: Option<&'static core::panic::Location<'static>>,
    (verdict, report): (Verdict, String),
) {
    #[cfg(aktor_shared_group)]
    {
        let failure = crate::AktorFailure::new(name, what, line, verdict);
        crate::group::telling::tell_open((failure, report));
    }
    #[cfg(not(aktor_shared_group))]
    {
        let _ = (what, line, verdict);
        print_late(&format!("Aktor: {name} broke and no app hears it"), &report);
    }
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
pub fn print_late(heading: &str, report: &str) {
    print_error(alloc::format!("{heading}\n{report}"));
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
pub fn report_after_callback(failure: &crate::RecordedFailure) {
    print_error(failure.report());
}

#[cfg(all(any(aktor_shared_group, feature = "local"), feature = "std"))]
fn print_error(text: String) {
    #[cfg(aktor_dedicated)]
    LateFailure::text(move || text).print();

    #[cfg(all(aktor_shared_group, not(aktor_dedicated)))]
    {
        #[wasm_bindgen::prelude::wasm_bindgen]
        extern "C" {
            #[wasm_bindgen(js_namespace = console, js_name = error)]
            fn console_error(message: &str);
        }

        console_error(&text);
    }

    #[cfg(not(aktor_shared_group))]
    {
        use std::io::Write;
        drop(writeln!(std::io::stderr(), "{text}"));
    }
}

#[cfg(aktor_dedicated)]
pub use late::{
    LAST_WORDS, LAST_WORDS_LIMIT, LateFailure, Unprinted, flush as flush_late, last_words,
    waiting as late_waiting,
};

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn in_aktor(file: &str) -> bool {
    let src = file!().len() - "report.rs".len();

    file.starts_with(&file!()[..src])
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn text(mut report: ErSnapshot) -> String {
    fn hide_lines(report: &mut ErSnapshot) {
        for row in &mut report.rows {
            match row {
                ErSnapshotRow::Error(entry) => {
                    entry.src_location.take_if(|line| in_aktor(&line.file));
                }
                ErSnapshotRow::Saved { saved, .. } => {
                    if let ErSavedKind::Snapshot(report) = &mut saved.kind {
                        hide_lines(report);
                    }
                }
            }
        }
    }

    hide_lines(&mut report);
    report.er_report()
}

#[cfg(all(any(aktor_shared_group, feature = "local"), target_has_atomic = "ptr"))]
pub(crate) type Stored<E> = ErSharedTree<E>;
#[cfg(all(
    any(aktor_shared_group, feature = "local"),
    not(target_has_atomic = "ptr")
))]
pub(crate) type Stored<E> = portable_atomic_util::Arc<ErTree<E>>;

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub struct RuntimeDroppedActor;

#[cfg(any(feature = "local", aktor_dedicated))]
pub const SHUTDOWN_CUT: ShutdownCut = ShutdownCut;
#[cfg(any(feature = "local", aktor_dedicated))]
#[derive(Debug)]
pub struct ShutdownCut;
#[cfg(any(feature = "local", aktor_dedicated))]
impl core::fmt::Display for ShutdownCut {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("not done when the grace was over, so it was dropped")
    }
}
#[cfg(any(feature = "local", aktor_dedicated))]
impl core::error::Error for ShutdownCut {}

#[cfg(any(aktor_stopping, feature = "local"))]
pub const DEPENDENCY_STOPPED: DependencyStopped = DependencyStopped;
#[cfg(any(aktor_stopping, feature = "local"))]
#[derive(Debug)]
pub struct DependencyStopped;
#[cfg(any(aktor_stopping, feature = "local"))]
impl core::fmt::Display for DependencyStopped {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("call stopped because its dependency closed")
    }
}
#[cfg(any(aktor_stopping, feature = "local"))]
impl core::error::Error for DependencyStopped {}

#[cfg(feature = "local")]
pub const STOPPED_BEFORE_DRAINING: &str = "runner stopped before draining its calls";

#[cfg(any(feature = "local", aktor_dedicated))]
#[derive(Er)]
pub(crate) struct JobCut {
    pub grace: Option<core::time::Duration>,
}

#[cfg(aktor_works)]
#[derive(Er)]
#[er(no_new)]
pub struct NotDone {
    msg: &'static str,
    #[er(fmt_skip)]
    pub at_stop: crate::AktorAtStop,
    #[er(fmt_skip)]
    pub is_gone: bool,
}
#[cfg(aktor_works)]
impl NotDone {
    pub fn of(work: &crate::work::Work) -> Self {
        Self {
            msg: match work.at_stop {
                crate::AktorAtStop::CantStop if work.cant_wait() => {
                    "still in there at the close, nobody can wake it"
                }
                _ if work.is_settled() => {
                    "its `end` is through, but its thread or something it started still ran when the grace was over"
                }
                crate::AktorAtStop::CanBeCut | crate::AktorAtStop::CantStop => {
                    "still running when the grace was over"
                }
                crate::AktorAtStop::MustFinish => {
                    "not done when the grace was over, it may not have saved everything"
                }
            },
            at_stop: work.at_stop,
            is_gone: false,
        }
    }

    #[cfg(any(aktor_tokio, aktor_browser_local))]
    pub fn dropped(work: &crate::work::Work) -> Self {
        Self {
            is_gone: true,
            ..Self::of(work)
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
#[er(no_new)]
pub struct LastInputLost {
    msg: &'static str,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
impl LastInputLost {
    pub fn stopped() -> Self {
        Self {
            msg: "the actor stopped before it got to the newest input",
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
#[er(no_new)]
pub struct PushesNeverRan {
    waiting: usize,
    calls: Vec<&'static str>,
}
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
impl PushesNeverRan {
    pub fn of(pushed: impl Iterator<Item = crate::AktorOperation>) -> Option<Self> {
        let mut calls: Vec<_> = pushed.map(|operation| operation.name).collect();
        let waiting = calls.len();
        calls.sort_unstable();
        calls.dedup();

        (waiting > 0).then_some(Self { waiting, calls })
    }

    #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_workers))]
    pub fn failure(self, source: AktorFailureSource<()>) -> AktorFailureInput {
        AktorFailureInput {
            tree: er_new!(source, self),
            uncounted: Some(Uncounted::BehindAnother),
            known: None,
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub struct EndTimeout {
    pub grace: core::time::Duration,
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub(crate) enum JobStopped {
    Refused,
    Aborted,
    ActorClosed,
}
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
impl JobStopped {
    pub fn report<E: 'static>(
        self,
        policy: crate::AktorAtStop,
        spawned_at: &'static core::panic::Location<'static>,
    ) -> (crate::AktorJobError<E>, String) {
        use crate::{AktorAtStop::*, AktorJobError};

        let error = match (&self, policy) {
            (Self::Refused, MustFinish) => AktorJobError::NeverRan,
            (Self::ActorClosed, MustFinish) => AktorJobError::Crashed,
            (Self::Refused | Self::ActorClosed, CanBeCut | CantStop) | (Self::Aborted, _) => {
                AktorJobError::Stopped
            }
        };
        let failure = er_new!(self).er_at(spawned_at);
        (error, failure.er_report())
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn reserve(grace: core::time::Duration) -> core::time::Duration {
    (grace / 10).min(core::time::Duration::from_millis(100))
}

#[cfg(aktor_shared_group)]
pub fn letting_go(grace: core::time::Duration) -> core::time::Duration {
    (grace / 4).min(core::time::Duration::from_secs(1))
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn end_budget(grace: core::time::Duration, owners: usize) -> core::time::Duration {
    let owners = u32::try_from(owners).unwrap_or(u32::MAX);
    grace.saturating_add(reserve(grace)).saturating_mul(owners)
}

// `Leave` can wait one grace longer than the ends need.
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn shutdown_budget(grace: core::time::Duration, owners: usize) -> core::time::Duration {
    end_budget(grace, owners).saturating_add(grace)
}

/// Without any grace `on_close` still has to say how it went.
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn callback_time(grace: core::time::Duration) -> core::time::Duration {
    if grace.is_zero() {
        core::time::Duration::from_secs(1)
    } else {
        grace
    }
}

// `on_close` can be one reserve late. After it the exit can wait another one for `main` and then print what's late.
// The last one is to get out before the watchdog kills us.
#[cfg(aktor_shared_group)]
pub fn callback_window(grace: core::time::Duration) -> core::time::Duration {
    let window = callback_time(grace).saturating_add(reserve(grace) * 3);
    #[cfg(aktor_dedicated)]
    let window = window.saturating_add(LAST_WORDS_LIMIT);

    window
}

// Actors we cut after the last `end` get the reserve to say they're gone, then `on_close` runs.
#[cfg(aktor_shared_group)]
pub fn after_ends(grace: core::time::Duration) -> core::time::Duration {
    reserve(grace).saturating_add(callback_window(grace))
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl Uncounted {
    pub const ALL: &[Self] = &[
        #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
        Self::BehindAnother,
        Self::WhileClosing,
        #[cfg(aktor_dedicated)]
        Self::Note,
    ];

    pub fn heading(self) -> &'static str {
        match self {
            Self::WhileClosing => "Not counted as a failure, it came up during the close:",
            #[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
            Self::BehindAnother => "Not counted on its own, it's because of the failure above:",
            #[cfg(aktor_dedicated)]
            Self::Note => "Not counted as a failure:",
        }
    }
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub const LOST_REPORT: &str = "Shutdown failed because its final report was unavailable";

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn application_error(report: crate::CloseRecord, text: String) -> String {
    let mut problems = report.problems();
    problems.retain(|problem| !included(&text, problem));

    let heading = problems.first().and_then(|first| first.strip_prefix(&text));
    if !text.is_empty()
        && !heading.is_some_and(|rest| rest.starts_with(" @ ") || rest.starts_with('\n'))
    {
        problems.insert(0, text);
    }
    problems.join("\n")
}

#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn failure_reports(failures: &[&RecordedFailure]) -> Vec<String> {
    let reports = said_once(failures).into_iter();
    reports.map(|(_, report)| report).collect()
}

// The app often closes with an error we already have, like a job's that came back out.
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn said_once(failures: &[&RecordedFailure]) -> Vec<(Option<Uncounted>, String)> {
    let reports: Vec<_> = failures.iter().map(|failure| failure.report()).collect();
    let from_app: Vec<_> = failures
        .iter()
        .map(|failure| matches!(failure.source, AktorFailureSource::AppFailed { .. }))
        .collect();

    let mut again = alloc::vec![false; reports.len()];
    for app in (0..reports.len()).filter(|&app| from_app[app]) {
        // "oops" is also the start of "oops\nmore", so take the longest.
        let copy = (0..reports.len())
            .filter(|&index| !from_app[index] && !again[index])
            .filter(|&index| included(&reports[app], &reports[index]))
            .max_by_key(|&index| reports[index].len());
        if let Some(copy) = copy {
            again[copy] = true;
        }
    }

    reports
        .into_iter()
        .zip(again)
        .zip(failures)
        .filter_map(|((report, again), failure)| (!again).then_some((failure.uncounted, report)))
        .collect()
}

#[cfg(any(aktor_shared_group, feature = "local"))]
fn included(report: &str, problem: &str) -> bool {
    let mut lines = problem.lines();
    let Some(first) = lines.next() else {
        return false;
    };

    let mut printed = report.lines();
    while let Some(line) = printed.next() {
        if let Some(indent) = line.strip_suffix(first)
            && indent.bytes().all(|byte| matches!(byte, b' ' | b'|'))
        {
            let mut rest = printed.clone();
            // er doesn't indent an empty line.
            let same = |line: &str| {
                rest.next().is_some_and(|next| {
                    next.strip_prefix(indent) == Some(line)
                        || line.is_empty() && next.trim_matches([' ', '|']).is_empty()
                })
            };

            if lines.clone().all(same) {
                return true;
            }
        }
    }

    false
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Er)]
struct NotUpErr {
    msg: &'static str,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn startup(report: crate::CloseRecord) -> String {
    let problems = report.problems();
    if problems.is_empty() {
        return text(er_new!(NotUpErr::new("it was closed during startup")).er_snapshot());
    }

    problems.join("\n")
}

#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
pub fn summary(shutdown: &crate::CloseRecord) -> ErResult<(), Shutdown> {
    let mut report: ErTree<_> = Shutdown.into();

    for failure in &shutdown.failures {
        report = below(report, failure.delivery.failure());
    }

    for actor in &shutdown.actors {
        if let Some(retirement) = actor
            .retirement()
            .filter(|retirement| *retirement != crate::OwnerExit::Released)
        {
            report = report.er_add(ActorNotReleased {
                actor: actor.name.clone(),
                retirement,
            });
        }

        if actor.ran_past_grace() {
            report = report.er_add(ActorPastGrace {
                actor: actor.name.clone(),
                kind: actor.kind,
            });
        }
    }

    if report.sub.is_empty() {
        return Ok(());
    }

    Err(report)
}

#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
#[derive(Er)]
pub struct Shutdown;

#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
#[derive(Er)]
struct ActorNotReleased {
    actor: String,
    retirement: crate::OwnerExit,
}

#[cfg(all(aktor_dedicated, any(aktor_shared_group, feature = "local")))]
#[derive(Er)]
struct ActorPastGrace {
    actor: String,
    kind: crate::AktorExecution,
}

#[cfg(aktor_works)]
pub fn said(failure: &crate::work::Trouble) -> (Verdict, String) {
    (Verdict::of(failure), text(failure.er_snapshot()))
}
