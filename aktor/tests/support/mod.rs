use std::{
    process::{Command, Output, Stdio},
    string::String,
    thread,
    time::{Duration, Instant},
    vec::Vec,
};

pub fn test_command(test: &str) -> Command {
    // Tests that abort on purpose don't need a core dump, and on a busy disk writing one
    // takes longer than the test waits. A limit of 1 makes the kernel skip it, also when
    // systemd-coredump is the handler. Each test process inherits it.
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

        let limit = getrlimit(Resource::Core);
        setrlimit(
            Resource::Core,
            Rlimit {
                current: Some(1),
                maximum: limit.maximum,
            },
        )
        .unwrap();
    }

    let executable = std::env::current_exe().unwrap();
    let listed = Command::new(&executable)
        .args(["--list", "--exact", test])
        .output()
        .unwrap();
    let names = String::from_utf8_lossy(&listed.stdout);
    let expected = std::format!("{test}: test");

    assert!(
        listed.status.success() && names.lines().any(|name| name == expected),
        "unknown test: {test}\n{names}\n{}",
        String::from_utf8_lossy(&listed.stderr)
    );

    let mut command = Command::new(executable);
    command.args([
        "--exact",
        test,
        "--nocapture",
        "--test-threads=1",
        "--format=pretty",
        "--color=never",
    ]);
    command
}

pub fn run_test(test: &str, case: &str) -> Output {
    use std::io::Read;

    let mut process = test_command(test)
        .env("AKTOR_TEST_CASE", case)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdout = process.stdout.take().unwrap();
    let mut stderr = process.stderr.take().unwrap();
    let output = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).unwrap();
        bytes
    });

    let errors = thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).unwrap();
        bytes
    });

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut timed_out = false;
    let status = loop {
        if let Some(status) = process.try_wait().unwrap() {
            break status;
        }

        if Instant::now() >= deadline {
            process.kill().unwrap();
            timed_out = true;
            break process.wait().unwrap();
        }

        thread::sleep(Duration::from_millis(10));
    };

    let output = Output {
        status,
        stdout: output.join().unwrap(),
        stderr: errors.join().unwrap(),
    };

    assert!(
        !timed_out,
        "process timed out: {}",
        String::from_utf8_lossy(&output.stderr)
    );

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
    use aktor::{AktorHooks, AktorKind, AktorNew, AktorStuck};

    AktorNew {
        name: "test".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async move || state),
        end: (),
        hooks: AktorHooks::NONE,
        capacity,
    }
}

#[cfg(feature = "tokio")]
pub async fn runner_app() -> aktor::AktorStarted<()> {
    aktor::aktor_start(aktor::AktorSetup {
        actors: (),
        grace: aktor::AktorGrace {
            duration: std::time::Duration::from_secs(1),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
        on_close: |_| {},
    })
    .await
    .unwrap()
    .0
}
