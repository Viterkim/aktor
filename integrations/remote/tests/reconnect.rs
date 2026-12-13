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

struct Process {
    child: Child,
    lines: Receiver<io::Result<String>>,
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Process {
    fn start(binary: &str, socket: &Path) -> ErTest<Self> {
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

    fn line(&self) -> ErTest<String> {
        Ok(self.lines.recv_timeout(TIMEOUT)??)
    }

    fn resume(&mut self) -> ErTest {
        let input = self.child.stdin.as_mut().er_test()?;
        input.write_all(b"continue\n")?;
        Ok(())
    }

    fn wait(&mut self) -> ErTest<ExitStatus> {
        drop(self.child.stdin.take());
        let deadline = Instant::now() + TIMEOUT;

        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }

            thread::sleep(Duration::from_millis(5));
        }

        Err("remote process timed out".into())
    }

    fn finish(mut self) -> ErTest<String> {
        let status = self.wait()?;
        let lines = self.lines.iter().collect::<io::Result<Vec<_>>>()?;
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
    assert!(original.line()?.contains("listening"));
    let mut client = Process::start(env!("CARGO_BIN_EXE_reconnect"), &socket)?;
    assert_eq!(client.line()?, "ready");

    original.child.kill()?;
    original.wait()?;

    client.resume()?;
    assert_eq!(client.line()?, "updating");
    client.resume()?;
    assert_eq!(client.line()?, "updated");

    let replacement = Process::start(server, &socket)?;
    assert!(replacement.line()?.contains("listening"));
    assert!(
        client
            .finish()?
            .contains("reconnected to replacement owner")
    );

    kill_process(Pid::from_child(&replacement.child), Signal::TERM)?;
    let output = replacement.finish()?;
    assert_eq!(
        output
            .matches("power manager closed after 1 cycles")
            .count(),
        1
    );
    assert!(!socket.try_exists()?);

    Ok(())
}
