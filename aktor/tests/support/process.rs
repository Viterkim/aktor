use std::{
    io::Read,
    process::{Command, Output, Stdio},
    string::String,
    thread,
    time::{Duration, Instant},
    vec::Vec,
};

pub fn test_command(test: &str) -> Command {
    // A limit of 1 also stops systemd-coredump.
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

pub fn run_process(test: &str, case: &str) -> Output {
    let mut process = test_command(test)
        .env("AKTOR_TEST_CASE", case)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let stdout = process.stdout.take().unwrap();
    let stderr = process.stderr.take().unwrap();
    let output = thread::spawn(move || read_all(stdout));
    let errors = thread::spawn(move || read_all(stderr));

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

    output
}

fn read_all(mut stream: impl Read) -> Vec<u8> {
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).unwrap();
    bytes
}
