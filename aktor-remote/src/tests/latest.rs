use super::*;
use er::*;
use pakke::{PakError, Reader, Writer};
use tokio::time::{sleep, timeout};

struct Counted {
    value: u32,
    count: Arc<std::sync::atomic::AtomicUsize>,
}

impl Pak for Counted {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        self.count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        writer.write(&self.value)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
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
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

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
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn running() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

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
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn receiver() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (updates, results) = target(&client, 9).latest();
    timeout(Duration::from_secs(2), results.seen(1))
        .await
        .er_test()?;

    drop(results);
    updates.send(1);
    drop(updates);

    timeout(Duration::from_secs(2), entered.notified())
        .await
        .er_test()?;
    release.notify_one();

    server.shutdown().await.er_test()?;
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn budget() -> ErTest {
    let (actors, actor) = actor().await?;
    let (_, release) = gates(&actor).await;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn invalid_retry_after_connect() -> ErTest {
    use aktor::call::RetryRequest;

    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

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
        Limits {
            max_connections: core::num::NonZeroUsize::MIN,
            ..limits()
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
    assert_eq!(history(&actor).await, [1, 2, 3]);

    drop(old);
    connection::finish(replacement, Duration::from_secs(1));
    server.shutdown().await.er(())?;
    actors.close_now().await;
    Ok(())
}

#[tokio::test]
async fn lost() -> ErTest {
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
        actors.close_now().await;
    }

    Ok(())
}

#[tokio::test]
async fn uncertain_retry() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
        Limits {
            max_frame: 128,
            ..limits()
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
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn backoff() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn obsolete() -> ErTest {
    let (actors, actor) = actor().await?;
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
        let reading = async move {
            tokio::io::copy(&mut incoming, &mut requests)
                .await
                .er::<ForwardErr>(())?;
            ErOk::<_, ForwardErr>(())
        };
        let writing = async move {
            loop {
                let answer = wire::read(&mut answers, wire::MAX_FRAME)
                    .await
                    .er::<ForwardErr>(())?;
                let held = matches!(answer, wire::Message::LatestAnswer { .. });
                if held {
                    captured.notify_one();
                    resumed.notified().await;
                }
                wire::write(&mut replies, answer, wire::MAX_FRAME)
                    .await
                    .er::<ForwardErr>(())?;
                if held {
                    break;
                }
            }

            tokio::io::copy(&mut answers, &mut replies)
                .await
                .er::<ForwardErr>(())?;
            ErOk::<_, ForwardErr>(())
        };
        tokio::try_join!(reading, writing)?;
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
    actors.close_now().await;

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
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
        .await
        .er_test()?;
    let client = Client::<State>::new(Address::from(&socket), client_options()).er_test()?;
    let (_updates, mut results) = target(&client, 9).latest();
    timeout(Duration::from_secs(2), results.seen(1))
        .await
        .er_test()?;

    let closing = actors.close_now();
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
        let server = Server::within(
            listen_address(Address::from(&socket)),
            &actor,
            limits(),
            if overdue {
                Duration::from_millis(30)
            } else {
                Duration::from_secs(1)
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
                er_assert_err!(closing.await)
                    .0
                    .0
                    .contains(&ServerFailure::session(Cause::Timeout))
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
        actors.close_now().await;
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
    let server = Server::listen(listen_address(Address::from(&socket)), &actor, limits())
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
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn rejected() -> ErTest {
    let (actors, actor) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let mut running = Box::pin(target(&actor, 1).into_future());
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }
    let directory = tempfile::tempdir().er_test()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(
        listen_address(Address::from(&socket)),
        &actor,
        Limits {
            max_connections: core::num::NonZeroUsize::MIN,
            max_frame: 4096,
            ..limits()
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
    let mut reply = read(&next).into_future();
    tokio::select! {
        result = timeout(Duration::from_secs(2), server.pending.notified()) => result.er_test()?,
        result = &mut reply => panic!("actor still blocked: {result:?}"),
    }

    release.notify_one();
    running.await.er_test()?;
    assert_eq!(reply.await.er_test()?.0, 1);

    drop((updates, results));
    let (error, _) = er_assert_err!(server.shutdown().await);
    assert_eq!(error.0, vec![ServerFailure::session(Cause::Closed); 2]);
    actors.close_now().await;

    Ok(())
}

#[tokio::test]
async fn failed_client_keeps_its_place() -> ErTest {
    use wire::Message;

    let (actors, actor) = actor().await?;
    let server = Server::listen(
        Address::Tcp("127.0.0.1:0".parse().er_test()?),
        &actor,
        Limits {
            max_connections: core::num::NonZeroUsize::MIN,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let client = Client::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut garbage = client.inner.open().await?.stream;

    let start = Message::Latest {
        operation: target::NAME.into(),
        session: None,
        generation: 1,
    };
    wire::write(&mut garbage, start, wire::MAX_FRAME).await?;
    let Message::LatestReady { session } = wire::read(&mut garbage, wire::MAX_FRAME).await? else {
        panic!("missing latest acknowledgement")
    };

    let update = Message::Update {
        session,
        revision: 1,
        input: Vec::new().into(),
    };
    wire::write(&mut garbage, update, wire::MAX_FRAME).await?;
    while wire::read(&mut garbage, wire::MAX_FRAME).await.is_ok() {}

    er_assert_err!(read(&client).await);

    drop(garbage);
    er_assert_err!(server.shutdown().await);
    actors.close_now().await;

    Ok(())
}
