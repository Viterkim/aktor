mod framing;
mod latest;
mod udp;

use super::*;
use crate::server::{
    Endpoint, Failures, Limits, ServerError, ServerFailure, framing::write_reply, open,
};
use aktor::{
    Aktor, AktorDefinition, AktorKind, AktorMain, AktorMainSetup, AktorMainStarting, AktorNew,
    AktorProcess, AktorStuck, Pak, aktor, aktor_main,
};
use er::*;
#[cfg(unix)]
use std::path::Path;
use std::{
    cell::Cell,
    future::{Future, poll_fn},
    num::NonZeroUsize,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    task::Poll,
    time::Duration,
};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
};

fn client_options() -> AktorClientOptions {
    AktorClientOptions {
        timeout: Duration::from_secs(5),
        retry_delay: Duration::from_millis(100),
        max_frame: MAX_FRAME,
        max_idle: 4,
        compress: false,
    }
}

fn listen_address(address: impl Into<AktorAddress>) -> AktorListenAddress {
    match address.into() {
        #[cfg(unix)]
        AktorAddress::Unix(path) => AktorListenAddress::Unix {
            path,
            permissions: 0o600,
        },
        AktorAddress::Tcp(address) => AktorListenAddress::Tcp(address),
        AktorAddress::Utp(address) => AktorListenAddress::Utp(address),
    }
}

fn limits() -> Limits {
    Limits {
        max_frame: MAX_FRAME,
        compress: false,
        max_connections: NonZeroUsize::new(32).unwrap(),
        io_timeout: Duration::from_secs(5),
    }
}

struct Server {
    address: AktorAddress,
    pending: Arc<Notify>,
    cancelled: Arc<Notify>,
    stop: watch::Sender<bool>,
    clients: Arc<crate::lock::Mutex<Vec<ErSharedTree<AktorClientFailure>>>>,
    running: JoinHandle<Vec<ErTree<ServerFailure>>>,
}
impl Server {
    async fn listen<A: Endpoint>(
        address: AktorListenAddress,
        actor: &A,
        options: Limits,
    ) -> Result<Self, (AktorListenError, String)> {
        Self::within(address, actor, options, Duration::from_secs(5)).await
    }

    async fn within<A: Endpoint>(
        address: AktorListenAddress,
        actor: &A,
        options: Limits,
        budget: Duration,
    ) -> Result<Self, (AktorListenError, String)> {
        let listening = open(address, actor, options, std::panic::Location::caller()).await?;
        let address = listening.address.clone();
        let (pending, cancelled) = listening.signals();
        let (stop, mut stopping) = watch::channel(false);
        let clients = Arc::new(crate::lock::Mutex::new(Vec::new()));
        let failed = clients.clone();
        let failures = Failures::new(move |error| failed.lock().push(error));

        Ok(Self {
            address,
            pending,
            cancelled,
            stop,
            clients,
            running: tokio::spawn(listening.run(
                async move {
                    let _ = stopping.changed().await;
                },
                budget,
                failures,
            )),
        })
    }

    async fn shutdown(self) -> ErResult<(), ServerError> {
        self.stop.send_replace(true);
        let app = self.running.await.unwrap();
        let clients = core::mem::take(&mut *self.clients.lock());

        if clients.is_empty() && app.is_empty() {
            return Ok(());
        }

        Err(ServerError::new(self.address).er_add(clients).er_add(app))
    }
}

struct State {
    value: Rc<Cell<u32>>,
    calls: Vec<u32>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

struct Release(Arc<Notify>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[derive(Pak, Er, PartialEq)]
struct Rejected(u32);

#[aktor(remote)]
async fn read(state: &State) -> u32 {
    state.value.get()
}

#[aktor(remote)]
fn increment(state: &mut State, amount: u32) -> Result<u32, Rejected> {
    state.value.set(state.value.get() + amount);
    Ok(state.value.get())
}

#[aktor]
async fn gates(state: &State) -> (Arc<Notify>, Arc<Notify>) {
    (state.entered.clone(), state.release.clone())
}

#[aktor(remote)]
async fn crash(_: &mut State) {
    panic!("remote owner failure");
}

#[aktor(remote)]
async fn slow(state: &mut State) -> u32 {
    state.value.set(state.value.get() + 1);
    state.entered.notify_one();
    state.release.notified().await;
    999
}

// pakke packs a list of zeros into a few bytes.
fn noise(size: usize) -> Vec<u8> {
    (0..size)
        .map(|index| index.wrapping_mul(index) as u8)
        .collect()
}

#[aktor(remote)]
async fn large(_: &State) -> Vec<u8> {
    noise(8192)
}

#[derive(Pak)]
struct Name(#[pak(max_len = 4)] String);

#[aktor(remote)]
async fn rename(state: &mut State, name: Name) {
    state.value.set(name.0.len() as u32);
}

#[aktor(remote)]
async fn echo(state: &mut State, bytes: Vec<u8>) -> Vec<u8> {
    state.value.set(state.value.get() + 1);
    bytes
}

#[aktor(remote)]
async fn target(state: &mut State, value: u32) -> Result<u32, Rejected> {
    state.calls.push(value);
    if value == 1 {
        state.entered.notify_one();
        state.release.notified().await;
    }

    if value == 0 {
        Err(Rejected(17))
    } else {
        Ok(value)
    }
}

#[aktor]
fn history(state: &State) -> Vec<u32> {
    state.calls.clone()
}

fn power() -> impl AktorDefinition<Aktor<State>> {
    AktorNew {
        name: "power".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || State {
            value: Rc::new(Cell::new(0)),
            calls: Vec::new(),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }),
        end: (),
    }
    .capacity(1)
}

fn main_app<F, S>(start: F) -> AktorMainSetup<F, S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    }
}

#[derive(Er)]
struct StartActorErr;
async fn actor() -> ErResult<AktorMain<Aktor<State>>, StartActorErr> {
    let app = main_app(async |app| app.start(power(), ()).await);
    aktor_main(app).await.er(())
}

#[tokio::test]
async fn network() -> ErTest {
    let address = ([127, 0, 0, 1], 0).into();

    for address in [
        AktorListenAddress::Tcp(address),
        AktorListenAddress::Utp(address),
    ] {
        let actor = actor().await?;
        let server = Server::listen(address, &actor, limits()).await.er_test()?;
        let client =
            AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
        assert_eq!(increment(&client, 7).await.er_test()??, 7);

        let address = server.address.clone();
        server.shutdown().await?;
        let restarted = Server::listen(listen_address(address), &actor, limits())
            .await
            .er_test()?;
        restarted.shutdown().await?;
        actor.close_now().await.er_test()?;
    }

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn socket_permissions() -> ErTest {
    use std::{fs, os::unix::fs::PermissionsExt};

    let directory = tempfile::tempdir()?;
    let path = directory.path().join("power.sock");
    let actor = actor().await?;

    for permissions in [0o660, 0o600] {
        let config = AktorListenAddress::Unix {
            path: path.clone(),
            permissions,
        };
        let server = Server::listen(config, &actor, limits()).await.er_test()?;
        let mode = fs::metadata(&path)?.permissions().mode();
        assert_eq!(mode & 0o777, permissions);
        server.shutdown().await?;
    }

    assert_eq!(
        fs::metadata(path.with_extension("sock.lock"))?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    actor.close_now().await.er_test()?;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn preset() -> ErTest {
    use aktor::testing::Preset;

    let app = main_app(async |app| {
        let rejects = Preset::new([increment::handler(async |_| Err(Rejected(88)))]);
        app.start(rejects, ()).await
    });
    let app = aktor_main(app).await.er_test()?;

    let address = AktorListenAddress::Tcp(([127, 0, 0, 1], 0).into());
    let server = Server::listen(address, &app, limits()).await.er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;

    assert_eq!(increment(&client, 7).await.er_test()?, Err(Rejected(88)));

    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn unavailable() -> ErTest {
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let client =
        AktorClient::<State>::new(AktorAddress::from(&socket), client_options()).er_test()?;
    let error = er_assert_err!(read(&client).await);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NeverRan);

    Ok(())
}

#[tokio::test]
async fn owner_failure() -> ErTest {
    for latest in [false, true] {
        for address in [
            AktorAddress::Tcp(([127, 0, 0, 1], 0).into()),
            AktorAddress::Utp(([127, 0, 0, 1], 0).into()),
        ] {
            let actor = actor().await?;
            let server = Server::listen(listen_address(address), &actor, limits())
                .await
                .er_test()?;
            let client =
                AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
            let answer = tokio::spawn(async move {
                if latest {
                    let (_updates, mut results) = crash(&client).latest();
                    results.next().await.unwrap()
                } else {
                    crash(&client).await
                }
            });
            tokio::time::timeout(Duration::from_secs(2), actor.wait_until_closed()).await?;

            tokio::time::timeout(Duration::from_secs(2), server.running).await??;

            let error =
                er_assert_err!(tokio::time::timeout(Duration::from_secs(1), answer).await??);
            assert!(error.1.contains("remote owner failure"), "{}", error.1);
            assert!(server.clients.lock().iter().any(|failure| {
                matches!(failure.top, AktorClientFailure::ActorCrashed { failure_id, .. } if Some(failure_id) == error.0.failure_id)
                    && failure.er_report().contains("remote owner failure")
            }));
        }
    }

    Ok(())
}

struct SlowToGo;
impl Drop for SlowToGo {
    fn drop(&mut self) {
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[aktor(remote)]
async fn peek(_: &SlowToGo) -> u32 {
    5
}

#[aktor(remote)]
async fn fall(_: &mut SlowToGo) {
    panic!("the owner fell");
}

#[tokio::test]
async fn idle_crash() -> ErTest {
    let slow = AktorNew {
        name: "slow to go".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || SlowToGo),
        end: (),
    };
    let app = main_app(async |app| app.start(slow, ()).await);
    let actor = aktor_main(app).await.er_test()?;
    let address = AktorListenAddress::Tcp(([127, 0, 0, 1], 0).into());
    let server = Server::listen(address, &actor, limits()).await.er_test()?;

    let idle = AktorClient::<SlowToGo>::new(server.address.clone(), client_options()).er_test()?;
    let (_updates, mut results) = peek(&idle).latest();
    results.next().await.er_test()?.er_test()?;

    let caller =
        AktorClient::<SlowToGo>::new(server.address.clone(), client_options()).er_test()?;
    er_assert_err!(fall(&caller).await);

    let ended = tokio::time::timeout(Duration::from_secs(2), results.next()).await?;
    let (_, report) = er_assert_err!(ended.er_test()?);
    assert!(report.contains("the owner fell"), "{report}");

    let error = er_assert_err!(server.shutdown().await);
    assert!(error.er_contains::<AktorClientFailure>());
    actor.wait_until_closed().await;

    Ok(())
}

#[cfg(unix)]
#[derive(Er)]
struct HandshakeErr;
#[cfg(unix)]
async fn proxy_pair(
    listener: &UnixListener,
    target: &Path,
) -> ErResult<(UnixStream, UnixStream), HandshakeErr> {
    let (mut client, _) = listener.accept().await.er(())?;
    let mut backend = UnixStream::connect(target).await.er(())?;
    let hello = wire::read(&mut client, wire::MAX_FRAME).await.er(())?;
    wire::write(&mut backend, hello, wire::MAX_FRAME)
        .await
        .er(())?;
    let ready = wire::read(&mut backend, wire::MAX_FRAME).await.er(())?;
    wire::write(&mut client, ready, wire::MAX_FRAME)
        .await
        .er(())?;
    Ok((client, backend))
}

#[cfg(unix)]
#[derive(Er)]
struct ForwardErr;
#[cfg(unix)]
fn lose_reply(
    path: &Path,
    target: &Path,
) -> ErResult<JoinHandle<ErResult<(), ForwardErr>>, ForwardErr> {
    let listener = UnixListener::bind(path).er(())?;
    let target = target.to_owned();

    Ok(tokio::spawn(async move {
        let (mut client, mut backend) = proxy_pair(&listener, &target).await.er(())?;
        let request = wire::read(&mut client, wire::MAX_FRAME).await.er(())?;
        let latest = matches!(request, wire::Message::Latest { .. });
        wire::write(&mut backend, request, wire::MAX_FRAME)
            .await
            .er(())?;
        if latest {
            let ready = wire::read(&mut backend, wire::MAX_FRAME).await.er(())?;
            wire::write(&mut client, ready, wire::MAX_FRAME)
                .await
                .er(())?;
            let update = wire::read(&mut client, wire::MAX_FRAME).await.er(())?;
            wire::write(&mut backend, update, wire::MAX_FRAME)
                .await
                .er(())?;
            loop {
                let response = wire::read(&mut backend, wire::MAX_FRAME).await.er(())?;
                if matches!(response, wire::Message::LatestAnswer { .. }) {
                    break;
                }
                wire::write(&mut client, response, wire::MAX_FRAME)
                    .await
                    .er(())?;
            }
        } else {
            wire::read(&mut backend, wire::MAX_FRAME).await.er(())?;
        }
        drop(client);
        connection::finish(backend, Duration::from_secs(2));

        let (mut client, _) = listener.accept().await.er(())?;
        let mut backend = UnixStream::connect(target).await.er(())?;
        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        Ok(())
    }))
}

#[cfg(unix)]
#[derive(Er)]
struct StopForwardingErr;
#[cfg(unix)]
async fn stop_forwarding(
    task: JoinHandle<ErResult<(), ForwardErr>>,
) -> ErResult<(), StopForwardingErr> {
    task.abort();
    match task.await {
        Ok(result) => result.er(()),
        Err(error) if error.is_cancelled() => Ok(()),
        Err(error) => er_bail!(StopForwardingErr, error),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn lost_reply() -> ErTest {
    let two = NonZeroUsize::new(2).unwrap();

    for latest in [false, true] {
        for retry in [false, true] {
            let actor = actor().await?;
            let directory = tempfile::tempdir()?;
            let socket = directory.path().join("power.sock");
            let proxy = directory.path().join("proxy.sock");
            let server = Server::listen(listen_address(&socket), &actor, limits())
                .await
                .er_test()?;
            let forwarding = lose_reply(&proxy, &socket)?;
            let client = AktorClient::<State>::new(proxy.into(), client_options()).er_test()?;

            let call = increment(&client, 1);
            let reply = if latest {
                let (_updates, mut results) = if retry {
                    call.attempts(two).latest()
                } else {
                    call.latest()
                };
                tokio::time::timeout(Duration::from_secs(2), results.next())
                    .await?
                    .er_test()?
            } else if retry {
                call.attempts(two).await
            } else {
                call.await
            };

            if retry {
                assert_eq!(reply.er_test()??, 2);
            } else {
                let (error, _) = er_assert_err!(reply);
                assert_eq!(error.outcome, AktorDeliveryOutcome::MayHaveRun);
                assert_eq!(read(&actor).await, 1);
            }

            stop_forwarding(forwarding).await?;
            server.shutdown().await?;
            actor.close_now().await.er_test()?;
        }
    }

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn stops_at_two() -> ErTest {
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let listener = UnixListener::bind(&socket)?;
    let client =
        AktorClient::<State>::new(AktorAddress::from(&socket), client_options()).er_test()?;

    let two = NonZeroUsize::new(2).unwrap();
    let mut call = increment(&client, 1).attempts(two).into_future();
    let mut called = 0;

    while called <= two.get() {
        tokio::select! {
            connection = listener.accept() => {
                drop(connection?);
                called += 1;
            }
            result = &mut call => {
                er_assert_err!(result);
                break;
            }
        }
    }

    assert_eq!(called, two.get());

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn interrupted_write() -> ErTest {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let listener = UnixListener::bind(&proxy)?;

    let forwarding = tokio::spawn(async move {
        let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;

        let mut prefix = [0; 8];
        client.read_exact(&mut prefix).await.er(())?;
        backend.write_all(&prefix).await.er(())?;
        drop(client);
        connection::finish(backend, Duration::from_secs(2));

        let (mut client, _) = listener.accept().await.er(())?;
        let mut backend = UnixStream::connect(socket).await.er(())?;
        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        ErOk::<_, ForwardErr>(())
    });
    let client =
        AktorClient::<State>::new(AktorAddress::from(&proxy), client_options()).er_test()?;
    let bytes = noise(1024 * 1024);
    let output = echo(&client, bytes.clone())
        .attempts(NonZeroUsize::new(2).unwrap())
        .await
        .er_test()?;
    assert_eq!(output, bytes);
    assert_eq!(read(&actor).await, 1);

    stop_forwarding(forwarding).await?;
    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn reconnect() -> ErTest {
    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    drop(std::os::unix::net::UnixListener::bind(&socket)?);
    let listen = || Server::listen(listen_address(&socket), &actor, limits());
    let server = listen().await.er_test()?;
    er_assert_err!(
        listen().await,
        AktorListenError::Bind {
            kind: std::io::ErrorKind::AddrInUse,
            ..
        }
    );
    let client =
        AktorClient::<State>::new(AktorAddress::from(&socket), client_options()).er_test()?;
    server.shutdown().await?;

    let (reply, server) = tokio::join!(
        increment(&client, 1).attempts(NonZeroUsize::new(4).unwrap()),
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            listen().await
        }
    );
    assert_eq!(reply.er_test()??, 1);

    server.er_test()?.shutdown().await?;
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn cancellation() -> ErTest {
    let actor = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let client =
        AktorClient::<State>::new(AktorAddress::from(&socket), client_options()).er_test()?;
    let mut call = slow(&client);

    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut call => panic!("slow call completed before release"),
    }
    drop(call);
    release.notify_one();

    assert_eq!(read(&client).await.er_test()?, 1);

    server.shutdown().await?;
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn deadline() -> ErTest {
    let actor = actor().await?;
    let (_, release) = gates(&actor).await;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let client = AktorClient::<State>::new(
        AktorAddress::from(&socket),
        AktorClientOptions {
            timeout: Duration::from_millis(50),
            ..client_options()
        },
    )
    .er_test()?;
    let error = er_assert_err!(slow(&client).await);

    assert_eq!(error.0.outcome, AktorDeliveryOutcome::MayHaveRun);
    release.notify_one();

    server.shutdown().await?;
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn publication() -> ErTest {
    use wire::Message;

    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;

    fn call(name: &str) -> Message<'_> {
        Message::Call {
            id: 1,
            operation: name.into(),
            input: (&[][..]).into(),
        }
    }

    let long = "nonexistent".repeat(30);
    let latest = Message::Latest {
        operation: read::NAME.into(),
        session: None,
        generation: 1,
    };
    let unknown = AktorRefusal::UnknownOperation;
    let omitted = AktorRefusal::UnadvertisedOperation;

    for (request, limit, refusal) in [
        (call(history::NAME), wire::MAX_FRAME, unknown),
        (call(&long), wire::MIN_FRAME, unknown),
        (call(read::NAME), wire::MAX_FRAME, omitted),
        (latest, wire::MAX_FRAME, omitted),
    ] {
        let mut operations = aktor::worker::Operations::for_remote::<State, ()>();
        operations.0.retain(|op| !op.starts_with(read::NAME));

        let mut stream = UnixStream::connect(&socket).await?;
        wire::write(
            &mut stream,
            Message::Hello {
                version: wire::VERSION,
                operations,
                max_frame: limit as u32,
            },
            wire::MAX_HANDSHAKE,
        )
        .await?;
        assert!(matches!(
            wire::read(&mut stream, limit).await?,
            Message::Ready { .. }
        ));

        let is_latest = matches!(request, Message::Latest { .. });
        wire::write(&mut stream, request, wire::MAX_FRAME).await?;
        let error = match wire::read(&mut stream, limit).await? {
            Message::Reject(error) if is_latest => error,
            Message::Answer {
                output: Err(error), ..
            } if !is_latest => error,
            _ => panic!("expected {refusal:?}"),
        };
        assert_eq!(error.refusal, Some(refusal));
    }

    let details = er_assert_err!(server.shutdown().await).er_report();
    assert!(!details.contains(long.as_str()), "{details}");
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn compatibility() -> ErTest {
    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let mut stream = UnixStream::connect(&socket).await?;
    // Version 2 with a list the way pakke 0.0.1 wrote it.
    let hello = wire::Frame::from(vec![0, 2, 1, 4, b'r', b'e', b'a', b'd', 128, 1]);
    hello.write(&mut stream).await?;

    let wire::Message::Reject(error) = wire::read(&mut stream, wire::MAX_FRAME).await? else {
        panic!("a client with another version got in");
    };
    assert!(matches!(
        error.refusal,
        Some(AktorRefusal::ProtocolMismatch { .. })
    ));

    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn frame_limit() -> ErTest {
    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(
        listen_address(&socket),
        &actor,
        Limits {
            max_frame: 128,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let listener = UnixListener::bind(&proxy)?;
    let forwarding = tokio::spawn(async move {
        let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;
        drop(listener);

        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        ErOk::<_, ForwardErr>(())
    });
    let client =
        AktorClient::<State>::new(AktorAddress::from(&proxy), client_options()).er_test()?;

    let error = er_assert_err!(echo(&client, noise(8192)).await);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NeverRan);
    er_assert_err!(
        rename(&client, Name("Bingo".into())).await,
        error if error.cause == AktorRemoteCause::Codec
    );
    er_assert_err!(
        large(&client).await,
        error if matches!(error.cause, AktorRemoteCause::ReplyTooLarge { .. })
    );
    er_assert_err!(echo(&client, noise(8192)).await, error if error.cause == AktorRemoteCause::Codec);
    assert_eq!(read(&client).await.er_test()?, 0);

    let (updates, mut results) = large(&client).latest();
    er_assert_err!(
        results.next().await.er_test()?,
        error if matches!(error.cause, AktorRemoteCause::ReplyTooLarge { .. })
    );

    drop((updates, results, client));
    forwarding.await??;
    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    actor.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn pending_disconnect() -> ErTest {
    for address in [
        AktorAddress::Tcp(([127, 0, 0, 1], 0).into()),
        AktorAddress::Utp(([127, 0, 0, 1], 0).into()),
    ] {
        let actor = actor().await?;
        let (entered, release) = gates(&actor).await;
        let mut running = slow(&actor);
        tokio::select! {
            _ = entered.notified() => {},
            _ = &mut running => panic!("slow call completed before release"),
        }

        let mut queued = increment(&actor, 10);
        assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut queued).poll(cx).is_pending())).await);

        let server = Server::listen(
            listen_address(address),
            &actor,
            Limits {
                max_connections: NonZeroUsize::MIN,
                ..limits()
            },
        )
        .await
        .er_test()?;
        let client =
            AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
        let mut pending = increment(&client, 100);
        tokio::select! {
            _ = server.pending.notified() => {},
            _ = &mut pending => panic!("remote request did not wait for admission"),
        }
        drop(pending);
        let cancelled =
            tokio::time::timeout(Duration::from_secs(5), server.cancelled.notified()).await;

        let next = AktorClient::<State>::new(server.address.clone(), client_options());

        release.notify_one();
        running.await;
        queued.await?;
        cancelled?;
        assert_eq!(read(&next.er_test()?).await.er_test()?, 11);

        server.shutdown().await?;
        actor.close_now().await.er_test()?;
    }

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn listener_stop() -> ErTest {
    let actor = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir()?;
    let server = Server::listen(
        listen_address(directory.path().join("power.sock")),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut call = slow(&client);

    tokio::select! {
        _ = entered.notified() => {},
        result = &mut call => panic!("slow call finished early: {result:?}"),
    }
    drop(call);

    tokio::time::timeout(Duration::from_secs(1), server.shutdown()).await??;
    release.notify_one();
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn stopping_admission() -> ErTest {
    let actor = actor().await?;
    let (entered, release) = gates(&actor).await;
    let mut running = slow(&actor);
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }

    let mut queued = increment(&actor, 10);
    assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut queued).poll(cx).is_pending())).await);

    let directory = tempfile::tempdir()?;
    let server = Server::listen(
        listen_address(directory.path().join("power.sock")),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut pending = increment(&client, 100);
    tokio::select! {
        _ = server.pending.notified() => {},
        _ = &mut pending => panic!("remote call did not wait in the line"),
    }
    let stopping = server.shutdown();
    release.notify_one();
    let (stopped, output) = tokio::join!(stopping, &mut pending);
    stopped?;
    assert_eq!(output.er_test()??, 111);
    running.await;
    queued.await?;
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[derive(Er)]
struct OpenClientErr;
#[cfg(unix)]
async fn raw_client(path: &Path) -> ErResult<UnixStream, OpenClientErr> {
    let mut stream = UnixStream::connect(path).await.er(())?;
    wire::write(
        &mut stream,
        wire::Message::Hello {
            version: wire::VERSION,
            operations: aktor::worker::Operations::for_remote::<State, ()>(),
            max_frame: wire::MAX_FRAME as u32,
        },
        wire::MAX_FRAME,
    )
    .await
    .er(())?;
    wire::read(&mut stream, wire::MAX_FRAME).await.er(())?;
    Ok(stream)
}

#[cfg(unix)]
#[tokio::test]
async fn protocol_deadlines() -> ErTest {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(&socket),
        &actor,
        Limits {
            max_connections: NonZeroUsize::MIN,
            io_timeout: Duration::from_millis(50),
            ..limits()
        },
    )
    .await
    .er_test()?;

    let mut silent = UnixStream::connect(&socket).await?;
    assert_eq!(silent.read(&mut [0]).await?, 0);

    for prefix in [&[0][..], &[0, 0, 1, 0, 0][..]] {
        let mut partial = raw_client(&socket).await?;
        partial.write_all(prefix).await?;
        assert_eq!(partial.read(&mut [0]).await?, 0);
    }

    let client =
        AktorClient::<State>::new(AktorAddress::from(&socket), client_options()).er_test()?;
    read(&client).await.er_test()?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    read(&client).await.er_test()?;

    let (mut stalled, _unread) = tokio::io::duplex(32);
    let error = er_assert_err!(
        write_reply(
            &mut stalled,
            &wire::Frame::from(vec![0; 1024]),
            Duration::from_millis(50)
        )
        .await
    );

    assert_eq!(error.top.cause, AktorRemoteCause::Timeout);

    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    actor.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn reordered_fields() -> ErTest {
    let actor = actor().await?;
    let server = {
        mod schema {
            use super::*;

            #[derive(Pak)]
            pub struct Point {
                x: u32,
                y: u32,
            }

            #[aktor(remote, name = "draw")]
            pub async fn draw(_: &State, _: Point) {}
        }

        let address = AktorListenAddress::Tcp(([127, 0, 0, 1], 0).into());
        Server::listen(address, &actor, limits()).await.er_test()?
    };

    {
        mod schema {
            use super::*;

            pub struct Role;

            #[derive(Pak)]
            pub struct Point {
                pub y: u32,
                pub x: u32,
            }

            #[aktor(remote, name = "draw", role = Role)]
            pub async fn draw(_: &State, _: Point) {}
        }

        let client =
            AktorClient::<State, schema::Role>::new(server.address.clone(), client_options())
                .er_test()?;
        let (error, _) = er_assert_err!(schema::draw(&client, schema::Point { x: 1, y: 2 }).await);
        assert_eq!(error.refusal, Some(AktorRefusal::UnsupportedOperation));
    }

    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    actor.close_now().await.er_test()?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn bad_input() -> ErTest {
    let actor = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;

    let mut stream = raw_client(&socket).await?;
    let call = wire::Message::Call {
        id: 1,
        operation: increment::NAME.into(),
        input: (&[][..]).into(),
    };
    wire::write(&mut stream, call, wire::MAX_FRAME).await?;
    let wire::Message::Answer {
        output: Err(error), ..
    } = wire::read(&mut stream, wire::MAX_FRAME).await?
    else {
        panic!("broken input got in")
    };
    assert_eq!(error.cause, AktorRemoteCause::Codec);

    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    actor.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
async fn served(
    address: AktorAddress,
    on_client_error: impl Fn((AktorClientFailure, String)) + Send + Sync + 'static,
) -> ErResult<AktorMain<Aktor<State>>, StartActorErr> {
    let socket = AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: aktor::AktorStart::Try(async move |power: Aktor<State>| {
            let options = AktorListenOptions {
                max_frame: MAX_FRAME,
                compress: false,
                max_connections: NonZeroUsize::new(32).unwrap(),
                io_timeout: Duration::from_secs(5),
                on_client_error,
            };

            listen(listen_address(address), &power, options).await
        }),
        end: (),
    };

    let app = main_app(async |app| -> ErResult<_, StartActorErr> {
        let power = app.start(power(), ()).await;
        app.start(socket, &power).await.er(())?;

        Ok(power)
    });

    aktor_main(app).await.er(())
}

#[cfg(unix)]
#[tokio::test]
async fn close_with_the_app() -> ErTest {
    let directory = tempfile::tempdir()?;
    let address = AktorAddress::from(directory.path().join("power.sock"));
    let app = served(address.clone(), |_| {}).await?;

    let (entered, release) = gates(&app).await;
    let client = AktorClient::<State>::new(address, client_options()).er_test()?;
    let mut call = slow(&client);
    tokio::select! {
        _ = entered.notified() => {},
        result = &mut call => panic!("slow call finished early: {result:?}"),
    }

    let closing = app.close_now();
    release.notify_one();

    assert_eq!(call.await.er_test()?, 999);
    closing.await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn garbage_client() -> ErTest {
    use tokio::io::AsyncWriteExt;

    for panics in [false, true] {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("power.sock");
        let (failed, mut client_errors) = tokio::sync::mpsc::unbounded_channel();
        let app = served(AktorAddress::from(&path), move |report| {
            let _ = failed.send(report);
            if panics {
                panic!("the client log is full");
            }
        })
        .await?;

        let mut stream = UnixStream::connect(&path).await?;
        stream.write_u32(u32::MAX).await?;

        let (failure, report) = tokio::time::timeout(Duration::from_secs(5), client_errors.recv())
            .await
            .expect("on_client_error never heard of the garbage")
            .er_test()?;
        let me = AktorPeer::Unix {
            pid: Some(std::process::id() as i32),
            uid: rustix::process::getuid().as_raw(),
        };
        assert!(
            matches!(&failure, AktorClientFailure::Session { client, .. } if *client == me),
            "{report}"
        );

        let closed = app.close_now().await;
        if panics {
            let (_, report) = er_assert_err!(closed);
            assert!(report.contains("the client log is full"), "{report}");
        } else {
            closed.er_test()?;
        }
    }

    Ok(())
}
