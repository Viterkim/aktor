use super::*;
use aktor::data::{DataError, Reader, Writer};
use er::*;
use tokio::time::{sleep, timeout};

struct Counted {
    value: u32,
    count: Arc<std::sync::atomic::AtomicUsize>,
}

impl AktorData for Counted {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        self.count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        writer.write(&self.value)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(Self {
            value: reader.read()?,
            count: Arc::default(),
        })
    }
}

#[aktor(remote, latest)]
async fn counted(_: &State, value: Counted) -> u32 {
    value.value
}

#[tokio::test]
async fn encoding() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (updates, mut results) = counted(
        &client,
        Counted {
            value: 1,
            count: count.clone(),
        },
    )
    .latest();
    for value in 2..=1000 {
        updates.send(Counted {
            value,
            count: count.clone(),
        });
    }
    results.next().await.er_test()?.er_test()?;
    assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 1);

    drop((updates, results));
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn queued() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let mut running = Box::pin(slow(&actor).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (updates, mut results) = target(&client, 2).latest();
    timeout(Duration::from_secs(2), results.seen(1))
        .await
        .er_test()?;
    let cloned = updates.clone();
    cloned.send(3);
    updates.send(4);
    timeout(Duration::from_secs(2), results.seen(3))
        .await
        .er_test()?;
    drop((updates, cloned));

    release.notify_one();
    running.await;
    assert_eq!(results.next().await.er_test()?.er_test()?.er_test()?, 4);
    assert!(results.next().await.is_none());
    assert_eq!(history(&actor).await, [4]);

    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn running() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (updates, mut results) = target(&client, 1).latest();
    timeout(Duration::from_secs(2), entered.notified())
        .await
        .er_test()?;
    for value in 2..=1000 {
        updates.send(value);
    }
    timeout(Duration::from_secs(2), results.seen(1000))
        .await
        .er_test()?;
    release.notify_one();

    assert_eq!(results.next().await.er_test()?.er_test()?.er_test()?, 1000);
    assert_eq!(history(&actor).await, [1, 1000]);
    updates.send(0);
    assert_eq!(
        results.next().await.er_test()?.er_test()?,
        Err(Rejected(17))
    );

    drop((updates, results));
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn independent() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let mut running = Box::pin(slow(&actor).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (first, mut a) = target(&client, 2).latest();
    let (second, mut b) = target(&client, 3).latest();
    timeout(Duration::from_secs(2), a.seen(1)).await.er_test()?;
    timeout(Duration::from_secs(2), b.seen(1)).await.er_test()?;
    first.send(4);
    timeout(Duration::from_secs(2), a.seen(2)).await.er_test()?;

    release.notify_one();
    running.await;
    assert_eq!(
        (
            a.next().await.er_test()?.er_test()?.er_test()?,
            b.next().await.er_test()?.er_test()?.er_test()?
        ),
        (4, 3)
    );

    drop((first, second, a, b));
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn receiver() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let mut running = Box::pin(slow(&actor).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        ServerOptions {
            max_connections: core::num::NonZeroUsize::MIN,
            ..server_options()
        },
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (updates, results) = target(&client, 9).latest();
    timeout(Duration::from_secs(2), results.seen(1))
        .await
        .er_test()?;
    drop(results);
    timeout(Duration::from_secs(2), server.cancelled.notified())
        .await
        .er_test()?;

    let next = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let reply = timeout(Duration::from_secs(2), read(&next).send())
        .await
        .er_test()?
        .er_test()?;
    release.notify_one();
    running.await;
    reply.await.er_test()?;
    assert!(history(&actor).await.is_empty());

    drop(updates);
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn budget() -> ErTest {
    let (actors, actor) = actor().await?;
    let (_, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(
        Address::from(&socket),
        ClientOptions {
            timeout: Duration::from_millis(150),
            ..client_options()
        },
    )
    .er_test()?;
    let (updates, mut results) = target(&client, 2).latest();
    results.next().await.er_test()?.er_test()?.er_test()?;
    sleep(Duration::from_millis(200)).await;
    updates.send(3);
    results.next().await.er_test()?.er_test()?.er_test()?;
    updates.send(1);
    let error = er_assert_err!(
        timeout(Duration::from_secs(2), results.next())
            .await
            .er_test()?
            .er_test()?
    );
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
    release.notify_one();

    drop((updates, results));
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn invalid_retry_after_connect() -> ErTest {
    use aktor::call::RetryRequest;

    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (updates, mut results) = increment(&client, 1).latest();
    results.next().await.er_test()?.er_test()?.er_test()?;

    let updates = updates.retry(AktorRetryOptions {
        attempts: core::num::NonZeroUsize::MIN,
        timeout: Duration::ZERO,
    });
    updates.send(10);
    let error = er_assert_err!(results.next().await.er_test()?);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NotAdmitted);
    assert_eq!(read(&actor).await.0, 1);

    drop((updates, results));
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn generations() -> ErTest {
    let directory = tempfile::tempdir().er_test()?;
    for address in [
        Address::Unix(directory.path().join("power.sock")),
        Address::Tcp("127.0.0.1:0".parse().er_test()?),
        #[cfg(feature = "udp")]
        Address::Udp("127.0.0.1:0".parse().er_test()?),
    ] {
        generation(address).await?;
    }

    Ok(())
}

#[derive(Er)]
struct GenerationErr;
async fn generation(address: Address) -> ErResult<(), GenerationErr> {
    use aktor::dispatch::DataCodec;
    use aktor::worker::Codec;
    use wire::Message;

    let (actors, actor) = actor().await.er(())?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let server = Server::listen(
        listen_address(address),
        &actor,
        ServerOptions {
            max_connections: core::num::NonZeroUsize::MIN,
            ..server_options()
        },
    )
    .await
    .er(())?;
    let client = Client::<State>::new(server.address.clone(), client_options()).er(())?;
    let mut old = client.inner.open().await.er(())?.stream;

    wire::write(
        &mut old,
        Message::Latest {
            operation: target::NAME.into(),
            session: None,
            generation: 1,
        },
        wire::MAX_FRAME,
    )
    .await
    .er(())?;
    let Message::LatestReady { session } = wire::read(&mut old, wire::MAX_FRAME).await.er(())?
    else {
        panic!("missing latest acknowledgement")
    };
    for revision in 1..=2 {
        wire::write(
            &mut old,
            Message::Update {
                session,
                revision,
                input: <DataCodec as Codec<(u32,)>>::encode(&(revision as u32,))
                    .er(())?
                    .into(),
            },
            wire::MAX_FRAME,
        )
        .await
        .er(())?;
        let _ = timeout(
            Duration::from_secs(2),
            wire::read(&mut old, wire::MAX_FRAME),
        )
        .await
        .er(())?
        .er(())?;
        if revision == 1 {
            timeout(Duration::from_secs(2), entered.notified())
                .await
                .er(())?;
        }
    }

    let mut replacement = timeout(Duration::from_secs(2), client.inner.open())
        .await
        .er(())?
        .er(())?
        .stream;
    wire::write(
        &mut replacement,
        Message::Latest {
            operation: target::NAME.into(),
            session: Some(session),
            generation: 2,
        },
        wire::MAX_FRAME,
    )
    .await
    .er(())?;
    let ready = timeout(
        Duration::from_secs(2),
        wire::read(&mut replacement, wire::MAX_FRAME),
    )
    .await
    .er(())?
    .er(())?;
    assert!(matches!(ready, Message::LatestReady { session: ready } if ready == session));
    wire::write(
        &mut replacement,
        Message::Update {
            session,
            revision: 3,
            input: <DataCodec as Codec<(u32,)>>::encode(&(3,)).er(())?.into(),
        },
        wire::MAX_FRAME,
    )
    .await
    .er(())?;
    let _ = timeout(
        Duration::from_secs(2),
        wire::read(&mut replacement, wire::MAX_FRAME),
    )
    .await
    .er(())?
    .er(())?;
    release.notify_one();
    let _ = timeout(
        Duration::from_secs(2),
        wire::read(&mut replacement, wire::MAX_FRAME),
    )
    .await
    .er(())?
    .er(())?;
    assert_eq!(history(&actor).await, [1, 3]);

    drop(old);
    connection::finish(replacement, Duration::from_secs(1));
    server.shutdown().await.er(())?;
    actors.close_now();
    actors.wait_until_closed().await;
    Ok(())
}

#[tokio::test]
async fn lost() -> ErTest {
    for retry in [true, false] {
        let (actors, actor) = actor().await?;
        let directory = tempfile::tempdir().er_test()?;
        let socket = directory.path().join("power.sock");
        let proxy = directory.path().join("proxy.sock");
        let server = Server::listen(
            listen_address(Address::from(&socket)),
            &actor,
            server_options(),
        )
        .await
        .er_test()?;
        let forwarding = lose_reply(&proxy, &socket).await?;
        let client = Client::<State>::new(Address::from(&proxy), client_options()).er_test()?;

        if retry {
            let (_updates, mut results) = increment(&client, 1)
                .retry(AktorRetryOptions {
                    attempts: core::num::NonZeroUsize::new(2).unwrap(),
                    timeout: Duration::from_secs(2),
                })
                .latest();
            assert_eq!(
                timeout(Duration::from_secs(2), results.next())
                    .await
                    .er_test()?
                    .er_test()?
                    .er_test()?
                    .er_test()?,
                2
            );
        } else {
            let (_updates, mut results) = increment(&client, 1).latest();
            let error = er_assert_err!(
                timeout(Duration::from_secs(2), results.next())
                    .await
                    .er_test()?
                    .er_test()?
            );
            assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
            assert_eq!(read(&actor).await.0, 1);
        }

        stop_forwarding(forwarding).await?;
        server.shutdown().await.er_test()?;
        actors.close_now();
        actors.wait_until_closed().await;
    }

    Ok(())
}

#[tokio::test]
async fn uncertain_retry() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let forwarding = lose_reply(&proxy, &socket).await?;
    let client = Client::<State>::new(
        Address::from(&proxy),
        ClientOptions {
            retry_delay: Duration::from_millis(200),
            ..client_options()
        },
    )
    .er_test()?;
    let (_updates, mut results) = echo(&client, vec![0; 1024])
        .retry(AktorRetryOptions {
            attempts: core::num::NonZeroUsize::new(2).unwrap(),
            timeout: Duration::from_secs(2),
        })
        .latest();
    timeout(Duration::from_secs(2), async {
        while read(&actor).await.0 == 0 {
            tokio::task::yield_now().await;
        }

        ErTest::Ok(())
    })
    .await
    .er_test()??;
    server.shutdown().await.er_test()?;
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        ServerOptions {
            max_frame: 128,
            ..server_options()
        },
    )
    .await
    .er_test()?;

    let error = er_assert_err!(
        timeout(Duration::from_secs(3), results.next())
            .await
            .er_test()?
            .er_test()?
    );
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);

    stop_forwarding(forwarding).await?;
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn backoff() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let proxy = directory.path().join("proxy.sock");
    let listener = UnixListener::bind(&proxy).er_test()?;
    let client = Client::<State>::new(Address::from(&proxy), client_options()).er_test()?;
    let (updates, mut results) = read(&client)
        .retry(AktorRetryOptions {
            attempts: core::num::NonZeroUsize::new(2).unwrap(),
            timeout: Duration::from_secs(5),
        })
        .latest();
    let forwarding = tokio::spawn(async move {
        let (first, _) = listener.accept().await.er(())?;
        drop(first);
        let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;
        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        ErOk::<_, ForwardErr>(())
    });
    timeout(Duration::from_secs(2), results.next())
        .await
        .er_test()?
        .er_test()?
        .er_test()?;

    drop((updates, results));
    forwarding.await??;
    server.shutdown().await.er_test()?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn obsolete() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let listener = UnixListener::bind(&proxy).er_test()?;
    let target_socket = socket.clone();
    let held = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let captured = held.clone();
    let resumed = release.clone();
    let forwarding = tokio::spawn(async move {
        let (client, backend) = proxy_pair(&listener, &target_socket).await.er(())?;
        let (mut incoming, mut replies) = client.into_split();
        let (mut answers, mut requests) = backend.into_split();
        let reading = async {
            tokio::io::copy(&mut incoming, &mut requests)
                .await
                .er::<ForwardErr>(())?;
            ErOk::<_, ForwardErr>(())
        };
        let mut writing = async || -> ErResult<(), ForwardErr> {
            let mut first = true;
            loop {
                let answer = wire::read(&mut answers, wire::MAX_FRAME).await.er(())?;
                if first && matches!(answer, wire::Message::LatestAnswer { .. }) {
                    first = false;
                    captured.notify_one();
                    resumed.notified().await;
                }
                wire::write(&mut replies, answer, wire::MAX_FRAME)
                    .await
                    .er::<ForwardErr>(())?;
            }
        };
        tokio::try_join!(reading, writing())?;
        ErOk::<_, ForwardErr>(())
    });
    let client = Client::<State>::new(Address::from(&proxy), client_options()).er_test()?;
    let (updates, mut results) = target(&client, 7).latest();
    timeout(Duration::from_secs(2), held.notified())
        .await
        .er_test()?;
    updates.send(8);
    release.notify_one();
    assert_eq!(
        timeout(Duration::from_secs(2), results.next())
            .await
            .er_test()?
            .er_test()?
            .er_test()?
            .er_test()?,
        8
    );

    updates.send(9);
    timeout(Duration::from_secs(2), async {
        while !results.buffered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .er_test()?;
    updates.send(10);
    assert_eq!(results.next().await.er_test()?.er_test()?.er_test()?, 10);

    drop((updates, results));
    server.shutdown().await.er_test()?;
    stop_forwarding(forwarding).await?;
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn actor_shutdown() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let mut running = Box::pin(slow(&actor).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }

    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (_updates, mut results) = target(&client, 9).latest();
    timeout(Duration::from_secs(2), results.seen(1))
        .await
        .er_test()?;

    actors.close_now();
    let closing = actors.wait_until_closed();
    let handle = aktor::listener::Handle::from(actor.clone());
    timeout(Duration::from_secs(2), handle.wait_closing())
        .await
        .er_test()?;
    release.notify_one();
    running.await;

    let (_, output) = timeout(Duration::from_secs(2), async {
        tokio::join!(closing, results.next())
    })
    .await
    .er_test()?;
    assert_eq!(output.er_test()?.er_test()?.er_test()?, 9);
    assert!(results.next().await.is_none());
    let _ = server.shutdown().await;

    Ok(())
}

#[tokio::test]
async fn shutdown() -> ErTest {
    for overdue in [false, true] {
        let (actors, actor) = actor().await?;
        let (entered, release) = gates(&actor).await;
        let directory = tempfile::tempdir().er_test()?;
        let socket = directory.path().join("power.sock");
        let server = Server::listen(
            listen_address(Address::from(&socket)),
            &actor,
            ServerOptions {
                shutdown_timeout: if overdue {
                    Duration::from_millis(30)
                } else {
                    Duration::from_secs(1)
                },
                ..server_options()
            },
        )
        .await
        .er_test()?;
        let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
        let (updates, mut results) = slow(&client).latest();
        timeout(Duration::from_secs(2), entered.notified())
            .await
            .er_test()?;
        let closing = server.shutdown();
        tokio::pin!(closing);

        if overdue {
            assert!(
                failures(er_assert_err!(closing.await).0).contains(&ServerFailure::ShutdownTimeout)
            );
            assert_eq!(
                er_assert_err!(results.next().await.er_test()?).0.outcome,
                AktorDeliveryOutcome::OutcomeUnknown
            );
            release.notify_one();
        } else {
            tokio::select! {
                _ = sleep(Duration::from_millis(20)) => release.notify_one(),
                _ = &mut closing => panic!("listener finished before accepted work"),
            }
            closing.await.er_test()?;
            assert_eq!(results.next().await.er_test()?.er_test()?, 999);
        }

        drop((updates, results));
        actors.close_now();
        actors.wait_until_closed().await;
    }

    Ok(())
}

#[tokio::test]
async fn runtime() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let unblock = Release(release);
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        server_options(),
    )
    .await
    .er_test()?;
    let (updates, mut results) = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let client = Client::<State>::new(Address::from(&socket), client_options()).unwrap();
            let session = target(&client, 1).latest();
            timeout(Duration::from_secs(2), entered.notified())
                .await
                .unwrap();
            timeout(Duration::from_secs(2), session.1.seen(1))
                .await
                .unwrap();
            session
        })
    })
    .await
    .er_test()?;

    let error = er_assert_err!(
        timeout(Duration::from_secs(2), results.next())
            .await
            .er_test()?
            .er_test()?
    );
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::OutcomeUnknown);
    assert!(matches!(
        error.0.cause,
        aktor::message::RemoteDeliveryCause::Remote {
            cause: Cause::Closed,
            ..
        }
    ));

    drop(updates);
    server.shutdown().await.er_test()?;
    drop(unblock);
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}

#[tokio::test]
async fn rejected() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let mut running = Box::pin(slow(&actor).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        ServerOptions {
            max_connections: core::num::NonZeroUsize::MIN,
            max_frame: 4096,
            ..server_options()
        },
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (updates, mut results) = echo(&client, vec![1]).latest();
    timeout(Duration::from_secs(2), results.seen(1))
        .await
        .er_test()?;
    let overflow = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let error = er_assert_err!(increment(&overflow, 100).await);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NotAdmitted);
    let (refused, mut refusal) = increment(&overflow, 100).latest();
    let error = er_assert_err!(refusal.next().await.er_test()?);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NotAdmitted);
    drop((refused, refusal));

    updates.send(vec![2]);
    timeout(Duration::from_secs(2), results.seen(2))
        .await
        .er_test()?;

    updates.send(vec![0; 8192]);
    er_assert_err!(results.next().await.er_test()?, error if matches!(error.cause, aktor::message::RemoteDeliveryCause::Remote { cause: Cause::Codec, .. }));

    timeout(Duration::from_secs(2), server.cancelled.notified())
        .await
        .er_test()?;
    let next = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let reply = timeout(Duration::from_secs(2), read(&next).send())
        .await
        .er_test()?
        .er_test()?;
    release.notify_one();
    running.await;
    assert_eq!(reply.await.er_test()?.0, 1);

    drop((updates, results));
    let (error, _) = er_assert_err!(server.shutdown().await);
    assert_eq!(
        failures(error),
        vec![ServerFailure::session(Cause::Closed); 2]
    );
    actors.close_now();
    actors.wait_until_closed().await;

    Ok(())
}
