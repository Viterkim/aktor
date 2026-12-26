pub mod process;

use std::{process::Output, string::String};

pub fn run_test(test: &str, case: &str) -> Output {
    let output = process::run_process(test, case);

    if output.status.success() {
        assert!(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .any(|line| line.starts_with("test result: ok. 1 passed; 0 failed;")),
            "test process did not finish: {test} ({case})\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    output
}

pub fn poll<F: std::future::Future + Unpin>(mut future: F) -> std::task::Poll<F::Output> {
    std::pin::Pin::new(&mut future)
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
}

#[derive(Default)]
pub struct CountWake(pub std::sync::atomic::AtomicUsize);
impl std::task::Wake for CountWake {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub fn thread_actor<S: Send + 'static>(
    state: S,
    capacity: usize,
) -> impl aktor::AktorDefinition<aktor::Aktor<S>> {
    use aktor::{AktorKind, AktorNew, AktorStuck};

    AktorNew {
        name: "test".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async move || state),
        end: (),
    }
    .capacity(capacity)
}

#[cfg(feature = "tokio")]
pub async fn runner_app() -> aktor::AktorMain<()> {
    aktor::aktor_main(aktor::AktorMainSetup {
        start: async |_| {},
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: std::time::Duration::from_secs(1),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .unwrap()
}
