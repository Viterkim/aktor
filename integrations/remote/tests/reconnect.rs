use er::*;
use rustix::process::{Pid, Signal, kill_process};
use std::{
    io::{self, BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Er)]
struct ReadLineErr {
    waited: Duration,
}

#[derive(Er)]
struct ResumeErr;

#[derive(Er)]
struct FinishErr;

struct Process {
    child: Child,
    lines: Receiver<io::Result<String>>,
}
impl Drop for Process {
    fn drop(&mut self) {
        if let Err(error) = self.child.kill() {
            eprintln!("kill remote process: {error}");
            return;
        }

        if let Err(error) = self.child.wait() {
            eprintln!("wait for remote process: {error}");
        }
    }
}
impl Process {
    fn start(binary: &str, socket: &Path) -> io::Result<Self> {
        let (reader, writer) = io::pipe()?;
        let (send, lines) = mpsc::channel();
        let child = Command::new(binary)
            .arg(socket)
            .stdin(Stdio::piped())
            .stdout(writer.try_clone()?)
            .stderr(writer)
            .spawn()?;
        let process = Self { child, lines };

        thread::spawn(move || {
            for line in BufReader::new(reader).lines() {
                if send.send(line).is_err() {
                    break;
                }
            }
        });

        Ok(process)
    }

    fn line(&self) -> ErResult<String, ReadLineErr> {
        self.lines.recv_timeout(TIMEOUT).er_flat().er(TIMEOUT)
    }

    fn resume(&mut self) -> ErResult<(), ResumeErr> {
        let input = self.child.stdin.as_mut().er(())?;
        input.write_all(b"continue\n").er(())
    }

    fn wait(&mut self) -> io::Result<ExitStatus> {
        drop(self.child.stdin.take());
        let deadline = Instant::now() + TIMEOUT;

        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }

            thread::sleep(Duration::from_millis(5));
        }

        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "remote process timed out",
        ))
    }

    fn finish(mut self) -> ErResult<String, FinishErr> {
        let status = self.wait().er(())?;
        let lines = self.lines.iter().collect::<io::Result<Vec<_>>>().er(())?;
        let output = lines.join("\n");

        assert!(status.success(), "{status}\n{output}");
        Ok(output)
    }
}

#[test]
fn reconnect() -> ErTest {
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = env!("CARGO_BIN_EXE_server");

    let mut original = Process::start(server, &socket)?;
    let started = original.line()?;
    assert!(started.contains("listening"), "{started}");

    let mut client = Process::start(env!("CARGO_BIN_EXE_reconnect"), &socket)?;
    assert_eq!(client.line()?, "ready");

    original.child.kill()?;
    original.wait()?;

    client.resume()?;
    assert_eq!(client.line()?, "updating");
    client.resume()?;
    assert_eq!(client.line()?, "updated");

    let replacement = Process::start(server, &socket)?;
    let started = replacement.line()?;
    assert!(started.contains("listening"), "{started}");

    client.finish()?;

    kill_process(Pid::from_child(&replacement.child), Signal::TERM)?;
    let output = replacement.finish()?;
    assert_eq!(
        output
            .matches("power manager closed after 1 cycles")
            .count(),
        1,
        "{output}"
    );
    assert!(!socket.try_exists()?);

    Ok(())
}
