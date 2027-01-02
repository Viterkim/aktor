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

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn test_app(grace: Duration) -> AktorApp {
    aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    })
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn test_runner(app: &AktorApp) -> AktorRunner {
    aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::Return,
    })
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn task_setup<Kind>(name: &str, kind: Kind, at_stop: AktorAtStop) -> AktorTaskSetup<Kind> {
    AktorTaskSetup {
        name: name.into(),
        kind,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop,
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub async fn start<S: 'static>(
    actor: impl AktorDefinition<Aktor<S>>,
) -> Result<(Aktor<S>, AktorApp), (AktorStartError<Infallible>, String)> {
    let app = test_app(Duration::from_secs(5));
    let actor = aktor_start(&app, actor).await?;

    Ok((actor, app))
}
