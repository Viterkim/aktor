pub mod process;

#[cfg(feature = "tokio")]
use aktor::*;
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
use std::convert::Infallible;
#[cfg(feature = "tokio")]
use std::time::Duration;
use std::{
    pin::Pin,
    string::String,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

pub fn run_test(test: &str, case: &str) {
    let output = process::run_process(test, case);
    assert!(
        output.status.success(),
        "{case}: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("test result: ok. 1 passed; 0 failed;")),
        "test process did not finish: {test} ({case})\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub fn poll<F: Future + Unpin>(mut future: F) -> Poll<F::Output> {
    Pin::new(&mut future).poll(&mut Context::from_waker(Waker::noop()))
}

// `timeout` polls the future again at the deadline, hiding lost wakeups.
#[cfg(feature = "tokio")]
pub async fn soon<F: Future>(missing: &str, future: F) -> F::Output {
    tokio::select! {
        biased;
        () = tokio::time::sleep(Duration::from_secs(10)) => panic!("{missing}"),
        output = future => output,
    }
}

#[derive(Default)]
pub struct CountWake(pub AtomicUsize);
impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn thread_definition<S: Send + 'static>(
    state: S,
    capacity: usize,
) -> impl AktorDefinition<Aktor<S>> {
    AktorNew {
        name: "test".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || state),
        end: (),
    }
    .capacity(capacity)
}

#[cfg(feature = "tokio")]
pub fn main_setup<F, S>(grace: Duration, start: F) -> AktorMainSetup<F, S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    }
}

#[cfg(feature = "tokio")]
pub fn runner_setup<F, S>(start: F) -> AktorRunnerSetup<F, S>
where
    F: AsyncFnOnce(&AktorRunnerStarting) -> S,
{
    AktorRunnerSetup {
        start,
        on_close: AktorOnClose::Return,
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn thread_setup(name: &str, at_stop: AktorAtStop) -> AktorThreadAsyncSetup {
    AktorThreadAsyncSetup {
        name: name.into(),
        kind: AktorThreadAsyncKind::Tokio,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerCloses,
        at_stop,
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn task_setup(name: &str, at_stop: AktorAtStop) -> AktorTaskSetup {
    AktorTaskSetup {
        name: name.into(),
        kind: AktorTaskKind::Tokio(tokio::runtime::Handle::current()),
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop,
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub async fn start<S: 'static>(
    actor: impl AktorDefinition<Aktor<S>>,
) -> Result<AktorMain<Aktor<S>>, (AktorStartError<Infallible>, String)> {
    aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
}

#[cfg(feature = "tokio")]
pub async fn runner_app() -> AktorMain<()> {
    aktor_main(main_setup(Duration::from_secs(1), async |_| {}))
        .await
        .unwrap()
}
