mod framing;
mod latest;
#[cfg(feature = "udp")]
mod udp;

use super::*;
use crate::server::{Endpoint, Failures, Limits, ServerError, ServerFailure, open};
use aktor::{
    Aktor, AktorDefinition, AktorGrace, AktorKind, AktorMain, AktorMainSetup, AktorMainStarting,
    AktorNew, AktorProcess, AktorShutdownReport, AktorStuck, AktorTryDefinition, Pak, aktor,
    aktor_main,
};
use er::*;
use std::{
    cell::Cell,
    future::{Future, poll_fn},
    path::Path,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Notify, watch},
    task::JoinHandle,
};

fn client_options() -> ClientOptions {
    ClientOptions {
        timeout: Duration::from_secs(5),
        retry_delay: Duration::from_millis(100),
        max_frame: 4 * 1024 * 1024,
    }
}

fn listen_address(address: Address) -> ListenAddress {
    match address {
        Address::Unix(path) => Address::Unix(UnixListenerOptions {
            path,
            permissions: 0o600,
        }),
        Address::Tcp(address) => Address::Tcp(address),
        #[cfg(feature = "udp")]
        Address::Udp(address) => Address::Udp(address),
    }
}

fn limits() -> Limits {
    Limits {
        max_frame: 4 * 1024 * 1024,
        max_connections: core::num::NonZeroUsize::new(32).unwrap(),
        io_timeout: Duration::from_secs(5),
    }
}

#[derive(Er)]
struct Failed(Vec<ServerFailure>);

struct Server {
    address: Address,
    pending: Arc<Notify>,
    cancelled: Arc<Notify>,
    stop: watch::Sender<bool>,
    clients: Arc<crate::lock::Mutex<Vec<ErSharedTree<ServerFailure>>>>,
    running: JoinHandle<Vec<ErTree<ServerFailure>>>,
}
impl Server {
    async fn listen<A: Endpoint>(
        address: ListenAddress,
        actor: &A,
        options: Limits,
    ) -> Result<Self, (ListenError, String)> {
        Self::within(address, actor, options, Duration::from_secs(5)).await
    }

    async fn within<A: Endpoint>(
        address: ListenAddress,
        actor: &A,
        options: Limits,
        budget: Duration,
    ) -> Result<Self, (ListenError, String)> {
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

    async fn shutdown(self) -> Result<(), (Failed, String)> {
        self.stop.send_replace(true);
        let app = self.running.await.unwrap();
        let mut errors = core::mem::take(&mut *self.clients.lock());
        errors.extend(app.into_iter().map(ErTree::er_share));
        let failures = errors.iter().map(|error| error.top.clone()).collect();

        er_all!(ServerError, errors)
            .map(drop)
            .er_split_with(|(_, report)| (Failed(failures), report))
    }
}

struct State {
    value: Rc<Cell<u32>>,
    reads: u32,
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

#[aktor(remote, latest)]
async fn read(state: &mut State) -> (u32, u32) {
    state.reads += 1;
    (state.value.get(), state.reads)
}

#[aktor(remote, latest)]
async fn increment(state: &mut State, amount: u32) -> Result<u32, Rejected> {
    if amount == 0 {
        return Err(Rejected(17));
    }

    state.value.set(state.value.get() + amount);
    Ok(state.value.get())
}

#[aktor]
async fn gates(state: &State) -> (Arc<Notify>, Arc<Notify>) {
    (state.entered.clone(), state.release.clone())
}

#[aktor(remote, latest)]
async fn crash(_: &mut State) {
    panic!("remote owner failure");
}

#[aktor(remote)]
async fn clear(state: &mut State) {
    state.value.set(0);
}

#[aktor(remote, latest)]
async fn slow(state: &mut State) -> u32 {
    state.value.set(state.value.get() + 1);
    state.entered.notify_one();
    state.release.notified().await;
    999
}

#[aktor(remote, latest)]
async fn large(_: &State) -> Vec<u8> {
    vec![0; 8192]
}

#[aktor(remote, latest)]
async fn echo(state: &mut State, bytes: Vec<u8>) -> Vec<u8> {
    state.value.set(state.value.get() + 1);
    bytes
}

#[aktor(remote, latest)]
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
async fn history(state: &State) -> Vec<u32> {
    state.calls.clone()
}

fn power() -> impl AktorDefinition<Aktor<State>> {
    AktorNew {
        name: "power".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: aktor::AktorStart::Ready(async || State {
            value: Rc::new(Cell::new(0)),
            reads: 0,
            calls: Vec::new(),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }),
        end: (),
    }
    .capacity(1)
}

fn main_app<F, S>(start: F) -> AktorMainSetup<F, fn(AktorShutdownReport), S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_close: |_| {},
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    }
}

#[derive(Er)]
struct StartActorErr;
async fn actor() -> ErResult<(AktorMain<Aktor<State>>, Aktor<State>), StartActorErr> {
    let app = main_app(async |app| app.start(power(), ()).await);
    let app = aktor_main(app).await.er(())?;

    let actor = Aktor::clone(&app);
    Ok((app, actor))
}

#[tokio::test]
async fn network() -> ErTest {
    let address = "127.0.0.1:0".parse().er_test()?;

    for address in [
        Address::Tcp(address),
        #[cfg(feature = "udp")]
        Address::Udp(address),
    ] {
        let (actors, actor) = actor().await?;
        let server = Server::listen(address, &actor, limits()).await.er_test()?;
        let client = Client::<State>::new(server.address.clone(), client_options()).er_test()?;
        assert_eq!(increment(&client, 7).await.er_test()?.er_test()?, 7);

        let (updates, mut results) = target(&client, 8).latest();
        drop(updates);
        assert_eq!(results.next().await.er_test()?.er_test()?.er_test()?, 8);

        let address = server.address.clone();
        server.shutdown().await.er_test()?;
        let restarted = Server::listen(listen_address(address), &actor, limits())
            .await
            .er_test()?;
        restarted.shutdown().await.er_test()?;
        actors.close_now().await;
    }

    Ok(())
}

#[tokio::test]
async fn restarted_lock_permissions() -> ErTest {
    use std::{fs, os::unix::fs::PermissionsExt};

    let directory = tempfile::tempdir().er_test()?;
    let path = directory.path().join("power.sock");
    let (actors, actor) = actor().await?;

    for permissions in [0o660, 0o600] {
        let config = UnixListenerOptions {
            path: path.clone(),
            permissions,
        };
        let server = Server::listen(Address::Unix(config), &actor, limits())
            .await
            .er_test()?;
        server.shutdown().await.er_test()?;
    }

    assert_eq!(
        fs::metadata(path.with_extension("sock.lock"))
            .er_test()?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    actors.close_now().await;
    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn preset() -> ErTest {
    use aktor::testing::Preset;

    let app = main_app(async |app| {
        let accepts = Preset::new([increment::handler(async |amount| Ok(amount))]);
        let rejects = Preset::new([increment::handler(async |_| Err(Rejected(88)))]);

        (app.start(accepts, ()).await, app.start(rejects, ()).await)
    });
    let app = aktor_main(app).await.er_test()?;
    let (accepts, rejects) = &*app;

    let directory = tempfile::tempdir().er_test()?;
    let a = directory.path().join("a.sock");
    let b = directory.path().join("b.sock");
    let first = Server::listen(listen_address(Address::from(&a)), accepts, limits())
        .await
        .er_test()?;
    let second = Server::listen(listen_address(Address::from(&b)), rejects, limits())
        .await
        .er_test()?;
    let a = Client::<State>::new(Address::Unix(a), client_options()).er_test()?;
    let b = Client::<State>::new(Address::Unix(b), client_options()).er_test()?;

    assert_eq!(increment(&a, 7).await.er_test()?, Ok(7));
    assert_eq!(increment(&b, 7).await.er_test()?, Err(Rejected(88)));
    first.shutdown().await.er_test()?;
    second.shutdown().await.er_test()?;
    app.close_now().await;

    Ok(())
}

#[tokio::test]
async fn unavailable() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let error = er_assert_err!(read(&client).await);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NotAdmitted);

    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    assert_eq!(read(&client).await.er_test()?.1, 1);
    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn retry_while_running() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let server = Server::listen(
        listen_address(Address::Unix(directory.path().join("power.sock"))),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(server.address.clone(), client_options()).er_test()?;

    let unblock = Release(release);
    let mut call = slow(&client).into_future();
    tokio::select! {
        _ = entered.notified() => {},
        result = &mut call => panic!("slow call finished early: {result:?}"),
    }
    let error = er_assert_err!(
        tokio::time::timeout(
            Duration::from_secs(1),
            call.retry(AktorRetryOptions {
                attempts: core::num::NonZeroUsize::MIN,
                timeout: Duration::from_millis(10),
            }),
        )
        .await
        .er_test()?
    );
    drop(unblock);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);

    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn owner_failure() -> ErTest {
    for latest in [false, true] {
        let directory = tempfile::tempdir().er_test()?;
        for address in [
            Address::Tcp("127.0.0.1:0".parse().er_test()?),
            Address::Unix(directory.path().join("power.sock")),
            #[cfg(feature = "udp")]
            Address::Udp("127.0.0.1:0".parse().er_test()?),
        ] {
            let (actors, actor) = actor().await?;
            let server = Server::listen(listen_address(address), &actor, limits())
                .await
                .er_test()?;
            let client =
                Client::<State>::new(server.address.clone(), client_options()).er_test()?;
            let answer = tokio::spawn(async move {
                if latest {
                    let (updates, mut results) = crash(&client).latest();
                    let output = results.next().await.unwrap();
                    assert!(results.next().await.is_none());
                    drop(updates);
                    output
                } else {
                    crash(&client).await
                }
            });
            let report = tokio::time::timeout(Duration::from_secs(2), actors.wait_until_closed())
                .await
                .er_test()?;
            assert!(report.failed());
            assert!(report.to_string().contains("remote owner failure"));

            let failures = tokio::time::timeout(Duration::from_secs(2), server.running).await??;
            for failure in failures {
                assert_eq!(failure.top, ServerFailure::ActorClosed);
            }

            let error =
                er_assert_err!(tokio::time::timeout(Duration::from_secs(1), answer).await??);
            assert!(error.1.contains("remote owner failure"));
        }
    }

    Ok(())
}

#[tokio::test]
async fn roundtrip() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;

    assert_eq!(increment(&client, 0).await.er_test()?, Err(Rejected(17)));
    increment(&actor, 2).await.er_test()?;
    increment(&client.clone(), 4).await.er_test()?.er_test()?;
    drop(client);

    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    assert_eq!(read(&client).await.er_test()?.0, 6);
    clear(&client).await.er_test()?;
    assert_eq!(read(&client).await.er_test()?.0, 0);

    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[derive(Er)]
struct HandshakeErr;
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

#[derive(Er)]
struct ForwardErr;
async fn lose_reply(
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

#[derive(Er)]
struct StopForwardingErr;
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

#[tokio::test]
async fn lost_reply() -> ErTest {
    for retry in [true, false] {
        let (actors, actor) = actor().await?;
        let directory = tempfile::tempdir().er_test()?;
        let socket = directory.path().join("power.sock");
        let proxy = directory.path().join("proxy.sock");
        let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
            .await
            .er_test()?;
        let forwarding = lose_reply(&proxy, &socket).await?;
        let client = Client::<State>::new(Address::from(&proxy), client_options()).er_test()?;

        if retry {
            assert_eq!(
                increment(&client, 1)
                    .retry(AktorRetryOptions {
                        attempts: core::num::NonZeroUsize::new(2).unwrap(),
                        timeout: Duration::from_secs(2)
                    })
                    .await
                    .er_test()?
                    .er_test()?,
                2
            );
        } else {
            let error = er_assert_err!(increment(&client, 1).await);
            assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
            assert_eq!(read(&actor).await.0, 1);
        }

        stop_forwarding(forwarding).await?;
        std::fs::remove_file(proxy)?;
        server.shutdown().await.er_test()?;
        actors.close_now().await;
    }

    Ok(())
}

#[tokio::test]
async fn retry_limit() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let listener = UnixListener::bind(&proxy).er_test()?;
    let (held, received) = tokio::sync::oneshot::channel();
    let forwarding = tokio::spawn(async move {
        let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;
        let request = wire::read(&mut client, wire::MAX_FRAME).await.er(())?;
        wire::write(&mut backend, request, wire::MAX_FRAME)
            .await
            .er(())?;

        wire::read(&mut backend, wire::MAX_FRAME).await.er(())?;
        held.send(()).er_val(|()| ForwardErr)?;
        core::future::pending::<ErResult<(), ForwardErr>>().await
    });
    let delay = Duration::from_secs(5);
    let client = Client::<State>::new(
        Address::from(&proxy),
        ClientOptions {
            retry_delay: delay,
            ..client_options()
        },
    )
    .er_test()?;
    let options = AktorRetryOptions {
        attempts: core::num::NonZeroUsize::new(2).unwrap(),
        timeout: Duration::from_secs(1),
    };
    let mut request = increment(&client, 1).retry(options).into_future();
    tokio::select! {
        result = received => result.unwrap(),
        output = &mut request => panic!("withheld reply arrived: {output:?}"),
    }

    tokio::time::pause();
    tokio::time::advance(options.timeout).await;
    // The timeout can still be pending right after advance(), and we need the next poll to start the retry delay.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let backoff = poll_fn(|cx| Poll::Ready(Pin::new(&mut request).poll(cx))).await;
    let mut request = request.retry(AktorRetryOptions {
        attempts: core::num::NonZeroUsize::MIN,
        ..options
    });
    tokio::time::advance(delay).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    let output = poll_fn(|cx| Poll::Ready(Pin::new(&mut request).poll(cx))).await;
    tokio::time::resume();
    stop_forwarding(forwarding).await?;
    let value = read(&actor).await.0;
    server.shutdown().await.er_test()?;
    actors.close_now().await;

    assert!(backoff.is_pending());
    let Poll::Ready(output) = output else {
        panic!("retry limit allowed another attempt")
    };
    let error = er_assert_err!(output);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
    assert_eq!(value, 1);

    Ok(())
}

#[tokio::test]
async fn interrupted_write() -> ErTest {
    use tokio::io::AsyncReadExt;

    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let listener = UnixListener::bind(&proxy).er_test()?;
    let target = socket.clone();

    let forwarding = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.er(())?;
        let mut backend = UnixStream::connect(&target).await.er(())?;
        let hello = wire::read(&mut client, wire::MAX_FRAME).await.er(())?;
        wire::write(&mut backend, hello, wire::MAX_FRAME)
            .await
            .er(())?;
        let ready = wire::read(&mut backend, wire::MAX_FRAME).await.er(())?;
        wire::write(&mut client, ready, wire::MAX_FRAME)
            .await
            .er(())?;

        let mut prefix = [0; 8];
        client.read_exact(&mut prefix).await.er(())?;
        use tokio::io::AsyncWriteExt;
        backend.write_all(&prefix).await.er(())?;
        drop(client);
        connection::finish(backend, Duration::from_secs(2));

        let (mut client, _) = listener.accept().await.er(())?;
        let mut backend = UnixStream::connect(target).await.er(())?;
        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        ErOk::<_, ForwardErr>(())
    });
    let client = Client::<State>::new(Address::from(&proxy), client_options()).er_test()?;
    let bytes = vec![23; 1024 * 1024];
    let executions = match echo(&client, bytes.clone())
        .retry(AktorRetryOptions {
            attempts: core::num::NonZeroUsize::new(2).unwrap(),
            timeout: Duration::from_secs(2),
        })
        .await
    {
        Ok(output) => {
            assert_eq!(output, bytes);
            1
        }
        Err(error) => {
            assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
            0
        }
    };
    assert_eq!(read(&actor).await.0, executions);

    stop_forwarding(forwarding).await?;
    let (error, _) = er_assert_err!(server.shutdown().await);
    assert_eq!(error.0, [ServerFailure::session(Cause::Connection)]);
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn reconnect() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    drop(std::os::unix::net::UnixListener::bind(&socket).er_test()?);
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    er_assert_err!(
        Server::listen(listen_address(Address::from(&socket)), &actor, limits()).await,
        ListenError {
            cause: Cause::Connection
        }
    );
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    server.shutdown().await.er_test()?;

    let (reply, server) = tokio::join!(
        increment(&client, 1).retry(AktorRetryOptions {
            attempts: core::num::NonZeroUsize::new(4).unwrap(),
            timeout: Duration::from_secs(1)
        }),
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            Server::listen(listen_address(Address::from(&socket)), &actor, limits())
                .await
                .unwrap()
        }
    );
    assert_eq!(reply.er_test()?.er_test()?, 1);

    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn cancellation() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let mut call = Box::pin(slow(&client).into_future());

    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut call => panic!("slow call completed before release"),
    }
    drop(call);
    release.notify_one();

    assert_eq!(read(&client).await.er_test()?.0, 1);

    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn deadline() -> ErTest {
    let (actors, actor) = actor().await?;
    let (_, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let error = er_assert_err!(
        slow(&client)
            .retry(AktorRetryOptions {
                attempts: core::num::NonZeroUsize::MIN,
                timeout: Duration::from_millis(50),
            })
            .await
    );

    assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
    release.notify_one();

    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn publication() -> ErTest {
    use wire::Message;

    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    let unknown = Rejection::UnknownOperation;
    let omitted = Rejection::UnadvertisedOperation;

    for (request, limit, reason) in [
        (call(history::NAME), wire::MAX_FRAME, unknown),
        (call(&long), wire::MIN_FRAME, unknown),
        (call(read::NAME), wire::MAX_FRAME, omitted),
        (latest, wire::MAX_FRAME, omitted),
    ] {
        let mut operations = aktor::worker::Operations::for_remote::<State, ()>();
        operations.0.retain(|op| !op.starts_with(read::NAME));

        let mut stream = UnixStream::connect(&socket).await.er_test()?;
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
            _ => panic!("expected {reason:?}"),
        };
        assert_eq!(
            (error.outcome, error.cause),
            (AktorDeliveryOutcome::NotAdmitted, Cause::Protocol)
        );
        assert_eq!(error.reason, reason);
        if reason == omitted {
            assert!(error.owner_report.unwrap().contains(read::NAME));
        }
    }

    let (error, details) = er_assert_err!(server.shutdown().await);
    assert_eq!(error.0, vec![ServerFailure::session(Cause::Protocol); 4]);
    assert!(details.contains(read::NAME));
    assert!(details.contains(&long[..128]));
    assert!(!details.contains(long.as_str()));
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn compatibility() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let mut stream = UnixStream::connect(&socket).await.er_test()?;
    use tokio::io::AsyncWriteExt;
    stream.write_u32(u32::MAX).await.er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    read(&client).await.er_test()?;

    let (error, _) = er_assert_err!(server.shutdown().await);
    assert_eq!(error.0, [ServerFailure::session(Cause::Protocol)]);
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn frame_limit() -> ErTest {
    er_assert_err!(
        wire::validate(wire::MIN_FRAME - 1),
        wire::FrameLimitErr::TooSmall { .. }
    );

    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        Limits {
            max_frame: 128,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let listener = UnixListener::bind(&proxy).er_test()?;
    let forwarding = tokio::spawn(async move {
        let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;
        drop(listener);

        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        ErOk::<_, ForwardErr>(())
    });
    let client = Client::<State>::new(Address::from(&proxy), client_options()).er_test()?;

    let error = er_assert_err!(echo(&client, vec![0; 8192]).await);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NotAdmitted);

    er_assert_err!(large(&client).await, error if matches!(error.cause, aktor::message::RemoteDeliveryCause::Remote { rejection: Some(Rejection::ReplyTooLarge { .. }), .. }));
    er_assert_err!(echo(&client, vec![0; 8192])
            .await, error if matches!(error.cause, aktor::message::RemoteDeliveryCause::Remote { cause: Cause::Codec, .. }));
    assert_eq!(read(&client).await.er_test()?.0, 0);

    let (updates, mut results) = large(&client).latest();
    er_assert_err!(results
            .next()
            .await
            .er_test()?, error if matches!(error.cause, aktor::message::RemoteDeliveryCause::Remote { cause: Cause::Codec, .. }));
    drop((updates, results));

    drop(client);
    forwarding.await??;
    let (error, _) = er_assert_err!(server.shutdown().await);
    assert_eq!(error.0, vec![ServerFailure::session(Cause::Codec); 2]);
    actors.close_now().await;
    Ok(())
}

#[tokio::test]
async fn pending_disconnect() -> ErTest {
    let directory = tempfile::tempdir().er_test()?;
    for address in [
        Address::Unix(directory.path().join("power.sock")),
        Address::Tcp("127.0.0.1:0".parse().er_test()?),
        #[cfg(feature = "udp")]
        Address::Udp("127.0.0.1:0".parse().er_test()?),
    ] {
        let (actors, actor) = actor().await?;
        let (entered, release) = gates(&actor).await;
        let mut running = Box::pin(slow(&actor).into_future());
        tokio::select! {
            _ = entered.notified() => {},
            _ = &mut running => panic!("slow call completed before release"),
        }

        let mut queued = increment(&actor, 10).into_future();
        assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut queued).poll(cx).is_pending())).await);

        let server = Server::listen(
            listen_address(address),
            &actor,
            Limits {
                max_connections: core::num::NonZeroUsize::MIN,
                ..limits()
            },
        )
        .await
        .er_test()?;
        let client = Client::<State>::new(server.address.clone(), client_options()).er_test()?;
        let mut pending = Box::pin(increment(&client, 100).into_future());
        tokio::select! {
            _ = server.pending.notified() => {},
            _ = &mut pending => panic!("remote request did not wait for admission"),
        }
        drop(pending);
        let cancelled =
            tokio::time::timeout(Duration::from_secs(5), server.cancelled.notified()).await;

        let next = Client::<State>::new(server.address.clone(), client_options());

        release.notify_one();
        running.await;
        queued.await.er_test()?;
        cancelled.er_test()?;
        read(&next.er_test()?).await.er_test()?;
        assert_eq!(read(&actor).await.0, 11);

        server.shutdown().await.er_test()?;
        actors.close_now().await;
    }

    Ok(())
}

#[tokio::test]
async fn listener_stop() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let server = Server::listen(
        listen_address(Address::Unix(directory.path().join("power.sock"))),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut call = slow(&client).into_future();

    tokio::select! {
        _ = entered.notified() => {},
        result = &mut call => panic!("slow call finished early: {result:?}"),
    }
    drop(call);

    tokio::time::timeout(Duration::from_secs(1), server.shutdown())
        .await
        .er_test()?
        .er_test()?;
    release.notify_one();
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn stopping_admission() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let mut running = Box::pin(slow(&actor).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }

    let mut queued = increment(&actor, 10).into_future();
    assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut queued).poll(cx).is_pending())).await);

    let directory = tempfile::tempdir().er_test()?;
    let server = Server::listen(
        listen_address(Address::Unix(directory.path().join("power.sock"))),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut pending = Box::pin(increment(&client, 100).into_future());
    tokio::select! {
        _ = server.pending.notified() => {},
        _ = &mut pending => panic!("remote call did not wait for queue space"),
    }
    let (stopped, output) = tokio::join!(server.shutdown(), &mut pending);
    stopped.er_test()?;
    assert_eq!(
        er_assert_err!(output).0.outcome,
        AktorDeliveryOutcome::NotAdmitted
    );
    release.notify_one();
    running.await;
    queued.await.er_test()?;
    assert_eq!(read(&actor).await.0, 11);
    actors.close_now().await;

    Ok(())
}

#[derive(Er)]
struct OpenClientErr;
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
    let _ = wire::read(&mut stream, wire::MAX_FRAME).await.er(())?;
    Ok(stream)
}

#[tokio::test]
async fn protocol_deadlines() -> ErTest {
    use tokio::io::AsyncWriteExt;

    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        Limits {
            max_connections: core::num::NonZeroUsize::MIN,
            io_timeout: Duration::from_millis(50),
            ..limits()
        },
    )
    .await
    .er_test()?;
    use tokio::io::AsyncReadExt;
    let mut silent = UnixStream::connect(&socket).await.er_test()?;
    assert_eq!(silent.read(&mut [0]).await.er_test()?, 0);

    for prefix in [&[0][..], &[0, 0, 1, 0, 0][..]] {
        let mut partial = raw_client(&socket).await?;
        partial.write_all(prefix).await.er_test()?;
        assert_eq!(partial.read(&mut [0]).await.er_test()?, 0);
    }

    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    read(&client).await.er_test()?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    read(&client).await.er_test()?;

    let (mut stalled, _unread) = tokio::io::duplex(32);
    let error = er_assert_err!(
        wire::write_reply(
            &mut stalled,
            &wire::Frame::from(vec![0; 1024]),
            Duration::from_millis(50)
        )
        .await
    );

    assert_eq!(error.top.cause, Cause::Timeout);

    let (error, _) = er_assert_err!(server.shutdown().await);
    assert_eq!(error.0, vec![ServerFailure::session(Cause::Timeout); 3]);
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn reordered_fields() -> ErTest {
    let (actors, actor) = actor().await?;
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

        let address = Address::Tcp("127.0.0.1:0".parse().er_test()?);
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

        let client = Client::<State, schema::Role>::new(server.address.clone(), client_options())
            .er_test()?;
        let (error, _) = er_assert_err!(schema::draw(&client, schema::Point { x: 1, y: 2 }).await);
        assert!(matches!(
            error.cause,
            aktor::message::RemoteDeliveryCause::Remote {
                rejection: Some(Rejection::UnsupportedOperation),
                ..
            }
        ));
    }

    er_assert_err!(server.shutdown().await);
    actors.close_now().await;
    Ok(())
}

#[tokio::test]
async fn rejection() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        Limits {
            max_frame: 4096,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let mut stream = UnixStream::connect(&socket).await.er_test()?;
    let incompatible = "incompatible".repeat(250);
    wire::write(
        &mut stream,
        wire::Message::Hello {
            version: wire::VERSION,
            operations: aktor::worker::Operations(vec![incompatible.clone()]),
            max_frame: 4096,
        },
        4096,
    )
    .await?;

    let response = tokio::time::timeout(Duration::from_secs(2), wire::read(&mut stream, 4096))
        .await
        .er_test()??;
    let wire::Message::Reject(error) = response else {
        panic!("missing rejection")
    };
    assert_eq!(error.cause, Cause::Protocol);
    assert_eq!(error.reason, Rejection::UnsupportedOperation);

    let (_, details) = er_assert_err!(server.shutdown().await);
    assert!(details.contains(&incompatible[..128]));
    assert!(!details.contains(incompatible.as_str()));
    actors.close_now().await;

    Ok(())
}

fn socket(
    address: ListenAddress,
    on_client_error: impl Fn(String) + Send + Sync + 'static,
) -> impl AktorTryDefinition<aktor::AktorTask<Address>, ListenError, Aktor<State>> {
    AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: aktor::AktorStart::Try(async move |power: Aktor<State>| {
            let options = ServerOptions {
                max_frame: 4 * 1024 * 1024,
                max_connections: core::num::NonZeroUsize::new(32).unwrap(),
                io_timeout: Duration::from_secs(5),
                on_client_error,
            };

            listen(address, &power, options).await
        }),
        end: (),
    }
}

async fn served(
    address: Address,
    on_client_error: impl Fn(String) + Send + Sync + 'static,
) -> ErResult<AktorMain<Aktor<State>>, StartActorErr> {
    let socket = socket(listen_address(address), on_client_error);
    let app = main_app(async |app| -> ErResult<_, StartActorErr> {
        let power = app.start(power(), ()).await;
        app.start(socket, &power).await.er(())?;

        Ok(power)
    });

    aktor_main(app).await.er(())
}

#[tokio::test]
async fn close_with_the_app() -> ErTest {
    let directory = tempfile::tempdir().er_test()?;
    let address = Address::from(directory.path().join("power.sock"));
    let app = served(address.clone(), |_| {}).await?;

    let (entered, release) = gates(&app).await;
    let client = Client::<State>::new(address, client_options()).er_test()?;
    let mut call = slow(&client).into_future();
    tokio::select! {
        _ = entered.notified() => {},
        result = &mut call => panic!("slow call finished early: {result:?}"),
    }

    let closing = app.close_now();
    release.notify_one();

    assert_eq!(call.await.er_test()?, 999);
    let report = closing.await;
    assert!(!report.failed(), "{report}");

    Ok(())
}

#[tokio::test]
async fn garbage_client() -> ErTest {
    use tokio::io::AsyncWriteExt;

    let directory = tempfile::tempdir().er_test()?;
    let path = directory.path().join("power.sock");
    let (failed, mut client_errors) = tokio::sync::mpsc::unbounded_channel();
    let app = served(Address::from(&path), move |report| {
        let _ = failed.send(report);
    })
    .await?;

    let mut stream = UnixStream::connect(&path).await.er_test()?;
    stream.write_u32(u32::MAX).await.er_test()?;

    client_errors.recv().await.er_test()?;
    let report = app.close_now().await;
    assert!(!report.failed(), "{report}");

    Ok(())
}
