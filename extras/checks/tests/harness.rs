use aktor_checks::{process::Process, server::Server};
use er::*;
use std::{
    env, fs,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

fn probe(address: SocketAddr) -> std::io::Result<String> {
    let timeout = Duration::from_secs(2);
    let mut socket = TcpStream::connect_timeout(&address, timeout)?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    write!(
        socket,
        "GET /__aktor_check HTTP/1.1\r\nHost: localhost\r\n\r\n"
    )?;

    let mut response = String::new();
    socket.read_to_string(&mut response)?;
    Ok(response)
}

#[test]
fn servers() -> ErTest {
    let root = tempfile::tempdir()?;
    fs::write(root.path().join("index.html"), "test page")?;
    let first = Server::start(root.path(), root.path())?;
    let second = Server::isolated(root.path(), root.path())?;

    assert_ne!(first.address, second.address);
    assert_ne!(first.token, second.token);

    for (server, isolated) in [(&first, false), (&second, true)] {
        let response = probe(server.address)?;

        assert!(response.ends_with(&server.token));
        assert_eq!(
            response.contains("Cross-Origin-Opener-Policy: same-origin"),
            isolated
        );
        assert_eq!(
            response.contains("Cross-Origin-Embedder-Policy: require-corp"),
            isolated
        );
    }

    let address = first.address;
    let token = first.token.clone();
    drop(first);

    // Another listener can claim the port as soon as our server releases it.
    match probe(address) {
        Ok(response) => assert!(!response.ends_with(&token)),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) => {}
        Err(error) => return Err(error.into()),
    }
    er_assert_err!(Server::start(&root.path().join("missing"), root.path()), error if error.kind() == std::io::ErrorKind::NotFound);

    Ok(())
}

fn child_command(mode: &str) -> std::io::Result<Command> {
    let mut command = Command::new(env::current_exe()?);
    command.args(["--ignored", "--exact", "child", "--nocapture"]);
    command.env("AKTOR_CHILD_MODE", mode);

    Ok(command)
}

#[test]
fn child_outcomes() -> ErTest {
    for (mode, expected) in [("success", 0), ("failure", 17)] {
        let mut child = Process::spawn(child_command(mode)?)?;
        let status = child.wait(Duration::from_secs(5))?;

        assert_eq!(status.code(), Some(expected));
    }

    let folder = tempfile::tempdir()?;
    er_assert_err!(Process::spawn(Command::new(folder.path().join("missing"))), error if error.kind() == std::io::ErrorKind::NotFound);

    Ok(())
}

#[test]
fn descendants() -> ErTest {
    for mode in [
        "success-with-child",
        "failure-with-child",
        "timeout-with-child",
    ] {
        let mut command = child_command(mode)?;
        command.stderr(Stdio::piped());
        let mut child = Process::spawn(command)?;
        let mut pipe = child.child.stderr().take().unwrap();
        let (send, received) = mpsc::channel();
        let reader = thread::spawn(move || {
            send.send(pipe.read(&mut [0])).unwrap();
            send.send(pipe.read(&mut [0])).unwrap();
        });

        let guard = Duration::from_secs(5);
        assert_eq!(
            received.recv_timeout(guard)??,
            1,
            "descendant never started"
        );

        let result = child.wait(if mode == "timeout-with-child" {
            Duration::ZERO
        } else {
            guard
        });

        match mode {
            "success-with-child" => assert_eq!(result?.code(), Some(0)),
            "failure-with-child" => assert_eq!(result?.code(), Some(17)),
            _ => {
                er_assert_err!(result, error if error.kind() == std::io::ErrorKind::TimedOut);
            }
        }

        drop(child);
        assert_eq!(
            received.recv_timeout(guard)??,
            0,
            "descendant survived {mode}"
        );
        reader.join().expect("pipe reader panicked");
    }

    Ok(())
}

#[test]
#[ignore]
fn child() -> ErTest {
    let mode = env::var("AKTOR_CHILD_MODE")?;
    if mode == "descendant" {
        std::io::stderr().write_all(b"!")?;
        thread::sleep(Duration::from_secs(60));
        return Ok(());
    }

    if mode.ends_with("with-child") {
        let mut descendant = child_command("descendant")?.spawn()?;
        let waiting = thread::spawn(move || descendant.wait());

        if mode.starts_with("timeout") {
            waiting.join().expect("descendant waiter panicked")?;
        }
    }

    std::process::exit(if mode.starts_with("failure") { 17 } else { 0 });
}
