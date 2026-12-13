#[cfg(windows)]
use process_wrap::std::JobObject;
#[cfg(unix)]
use process_wrap::std::ProcessGroup;
use process_wrap::std::{ChildWrapper, CommandWrap};
use std::{
    fs, io,
    process::{Command, ExitStatus, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

pub struct Process {
    pub child: Box<dyn ChildWrapper>,
}
impl Process {
    pub fn spawn(command: Command) -> io::Result<Self> {
        let mut command = CommandWrap::from(command);

        #[cfg(unix)]
        command.wrap(ProcessGroup::leader());
        #[cfg(windows)]
        command.wrap(JobObject);

        Ok(Self {
            child: command.spawn()?,
        })
    }

    pub fn wait(&mut self, timeout: Duration) -> io::Result<ExitStatus> {
        let deadline = Instant::now() + timeout;

        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }

            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "child process timed out",
                ));
            }

            thread::sleep(Duration::from_millis(5));
        }
    }
}
impl Drop for Process {
    fn drop(&mut self) {
        // Kill descendants even if their parent already returned successfully.
        if let Err(error) = self.child.start_kill()
            && error.kind() != io::ErrorKind::NotFound
        {
            #[cfg(unix)]
            let gone = error.raw_os_error() == Some(libc::ESRCH);
            #[cfg(not(unix))]
            let gone = false;
            if !gone {
                crate::cleanup_failed(format_args!("child process kill: {error}"));
                return;
            }
        }
        if let Err(error) = self.child.wait() {
            crate::cleanup_failed(format_args!("child process wait: {error}"));
        }
    }
}

pub fn output(mut command: Command, timeout: Duration) -> io::Result<Output> {
    let stdout = tempfile::NamedTempFile::new()?;
    let stderr = tempfile::NamedTempFile::new()?;

    command
        .stdout(Stdio::from(stdout.reopen()?))
        .stderr(Stdio::from(stderr.reopen()?));

    let mut process = Process::spawn(command)?;
    let status = process.wait(timeout)?;

    Ok(Output {
        status,
        stdout: fs::read(stdout.path())?,
        stderr: fs::read(stderr.path())?,
    })
}
