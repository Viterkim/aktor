use super::*;
use er::*;
use pakke::{Encode, PakError, Reader, Writer};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::time::{sleep, timeout};

fn loopback() -> AktorListenAddress {
    AktorListenAddress::Tcp(([127, 0, 0, 1], 0).into())
}

struct Counted {
    value: u32,
    count: Arc<AtomicUsize>,
}
impl Encode for Counted {
    type Bytes = Vec<u8>;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        self.count.fetch_add(1, Ordering::Relaxed);
        writer.write(&self.value)
    }
}
impl Pak for Counted {
    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        Ok(Self {
            value: reader.read()?,
            count: Arc::default(),
        })
    }
}

#[aktor(remote)]
async fn counted(_: &State, value: Counted) -> u32 {
    value.value
}

#[tokio::test]
async fn encoding() -> ErTest {
    let (actor, app) = actor().await?;
    let server = Server::listen(loopback(), &actor, limits())
        .await
        .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let count = Arc::new(AtomicUsize::new(0));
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
    assert_eq!(count.load(Ordering::Relaxed), 1);

    drop((updates, results));
    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn running() -> ErTest {
    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let server = Server::listen(loopback(), &actor, limits())
        .await
        .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let (updates, mut results) = target(&client, 1).latest();
    timeout(Duration::from_secs(2), entered.notified()).await?;
    for value in 2..=1000 {
        updates.send(value);
    }
    timeout(Duration::from_secs(2), results.seen(1000)).await?;
    release.notify_one();

    assert_eq!(results.next().await.er_test()?.er_test()??, 1000);
    assert_eq!(history(&actor).await, [1, 1000]);
    updates.send(0);
    assert_eq!(
        results.next().await.er_test()?.er_test()?,
        Err(Rejected(17))
    );

    drop((updates, results));
    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn receiver() -> ErTest {
    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let server = Server::listen(loopback(), &actor, limits())
        .await
        .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let (updates, results) = target(&client, 9).latest();
    timeout(Duration::from_secs(2), results.seen(1)).await?;

    drop(results);
    let last = updates.clone();
    drop(updates);
    sleep(Duration::from_millis(50)).await;
    last.send(1);
    drop(last);

    timeout(Duration::from_secs(2), entered.notified()).await?;
    release.notify_one();

    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn budget() -> ErTest {
    let (actor, app) = actor().await?;
    let (_, release) = gates(&actor).await;
    let server = Server::listen(loopback(), &actor, limits())
        .await
        .er_test()?;
    let client = AktorClient::<State>::new(
        server.address.clone(),
        AktorClientOptions {
            timeout: Duration::from_secs(1),
            ..client_options()
        },
    )
    .er_test()?;
    let (updates, mut results) = target(&client, 2).latest();
    results.next().await.er_test()?.er_test()??;
    sleep(Duration::from_millis(1100)).await;

    for turn in 1..=150 {
        updates.send(1);
        sleep(Duration::from_millis(10)).await;
        if turn % 10 == 0 {
            release.notify_one();
        }
    }
    updates.send(3);
    release.notify_one();
    results.next().await.er_test()?.er_test()??;

    let stuck = async {
        loop {
            tokio::select! {
                result = results.next() => if let Err(error) = result.er_test()? {
                    return ErTest::Ok(error);
                },
                () = sleep(Duration::from_millis(10)) => updates.send(1),
            }
        }
    };
    let error = timeout(Duration::from_secs(5), stuck).await??;
    assert_eq!(error.0.cause, AktorRemoteCause::Timeout);

    drop((updates, results));
    server.shutdown().await?;
    release.notify_one();
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn generations() -> ErTest {
    use aktor::dispatch::DataCodec;
    use aktor::worker::Codec;
    use wire::Message;

    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let server = Server::listen(
        AktorListenAddress::Utp(([127, 0, 0, 1], 0).into()),
        &actor,
        Limits {
            max_connections: NonZeroUsize::MIN,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut old = client.inner.open().await?.stream;

    wire::write(
        &mut old,
        Message::Latest {
            operation: target::NAME.into(),
            session: None,
            generation: 1,
        },
        wire::MAX_FRAME,
    )
    .await?;
    let Message::LatestReady { session } = wire::read(&mut old, wire::MAX_FRAME).await? else {
        panic!("missing latest acknowledgement")
    };
    for revision in 1..=2 {
        wire::write(
            &mut old,
            Message::Update {
                session,
                revision,
                input: <DataCodec as Codec<(u32,)>>::encode(&(revision as u32,))
                    .er_test()?
                    .into(),
            },
            wire::MAX_FRAME,
        )
        .await?;
        timeout(
            Duration::from_secs(2),
            wire::read(&mut old, wire::MAX_FRAME),
        )
        .await??;
        if revision == 1 {
            timeout(Duration::from_secs(2), entered.notified()).await?;
        }
    }

    let mut replacement = timeout(Duration::from_secs(2), client.inner.open())
        .await??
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
    .await?;
    let ready = timeout(
        Duration::from_secs(2),
        wire::read(&mut replacement, wire::MAX_FRAME),
    )
    .await??;
    assert!(matches!(ready, Message::LatestReady { session: ready } if ready == session));
    wire::write(
        &mut replacement,
        Message::Update {
            session,
            revision: 3,
            input: <DataCodec as Codec<(u32,)>>::encode(&(3,))
                .er_test()?
                .into(),
        },
        wire::MAX_FRAME,
    )
    .await?;
    timeout(
        Duration::from_secs(2),
        wire::read(&mut replacement, wire::MAX_FRAME),
    )
    .await??;
    release.notify_one();
    timeout(
        Duration::from_secs(2),
        wire::read(&mut replacement, wire::MAX_FRAME),
    )
    .await??;
    assert_eq!(history(&actor).await, [1, 3]);

    drop(old);
    connection::spawn_drain(replacement, Duration::from_secs(1));
    server.shutdown().await?;
    app.close_now().await.er_test()?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn clean_restart() -> ErTest {
    let (actor, app) = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = AktorAddress::Unix(directory.path().join("power.sock"));
    let listen = || Server::listen(listen_address(socket.clone()), &actor, limits());
    let client = AktorClient::<State>::new(socket.clone(), client_options()).er_test()?;

    let server = listen().await.er_test()?;
    let (updates, mut results) = increment(&client, 1)
        .attempts(NonZeroUsize::new(3).unwrap())
        .latest();
    let (_updates, mut no_retry) = target(&client, 9).latest();

    results.next().await.er_test()?.er_test()??;
    no_retry.next().await.er_test()?.er_test()??;
    server.shutdown().await?;
    assert!(no_retry.next().await.is_none());

    let server = listen().await.er_test()?;
    updates.send(1);
    let answer = timeout(Duration::from_secs(2), results.next()).await?;
    assert_eq!(answer.er_test()?.er_test()??, 2);

    server.shutdown().await?;
    let disconnected = timeout(Duration::from_secs(2), results.next()).await?;
    let error = er_assert_err!(disconnected.er_test()?);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NeverRan);

    app.close_now().await.er_test()?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn uncertain_retry() -> ErTest {
    let (actor, app) = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let forwarding = lose_reply(&proxy, &socket)?;
    let client = AktorClient::<State>::new(
        AktorAddress::from(&proxy),
        AktorClientOptions {
            retry_delay: Duration::from_millis(200),
            ..client_options()
        },
    )
    .er_test()?;
    let (_updates, mut results) = echo(&client, noise(1024))
        .attempts(NonZeroUsize::new(2).unwrap())
        .latest();
    timeout(Duration::from_secs(2), async {
        while read(&actor).await == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;

    server.shutdown().await?;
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

    let answer = timeout(Duration::from_secs(3), results.next()).await?;
    let error = er_assert_err!(answer.er_test()?);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::MayHaveRun);

    stop_forwarding(forwarding).await?;
    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn backoff() -> ErTest {
    let (actor, app) = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let proxy = directory.path().join("proxy.sock");
    let listener = UnixListener::bind(&proxy)?;
    let client = AktorClient::<State>::new(
        AktorAddress::from(&proxy),
        AktorClientOptions {
            retry_delay: Duration::from_millis(300),
            ..client_options()
        },
    )
    .er_test()?;
    let (updates, mut results) = target(&client, 2)
        .attempts(NonZeroUsize::new(2).unwrap())
        .latest();
    let (disconnect, disconnected) = tokio::sync::oneshot::channel();
    let forwarding = tokio::spawn(async move {
        let (first, _) = listener.accept().await.er(())?;
        let disconnected_at = tokio::time::Instant::now();
        drop(first);
        disconnect.send(()).er_val(|()| ForwardErr)?;
        let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;
        let retry_delay = disconnected_at.elapsed();
        tokio::io::copy_bidirectional(&mut client, &mut backend)
            .await
            .er(())?;
        ErOk::<_, ForwardErr>(retry_delay)
    });

    disconnected.await?;
    for _ in 0..10 {
        sleep(Duration::from_millis(10)).await;
        updates.send(3);
    }
    let answer = timeout(Duration::from_secs(2), results.next()).await?;
    answer.er_test()?.er_test()??;

    drop((updates, results));
    let retry_delay = forwarding.await??;
    assert!(retry_delay >= Duration::from_millis(250), "{retry_delay:?}");

    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn silent_server() -> ErTest {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let client = AktorClient::<State>::new(
        AktorAddress::Tcp(listener.local_addr()?),
        AktorClientOptions {
            timeout: Duration::from_millis(300),
            ..client_options()
        },
    )
    .er_test()?;
    let (updates, mut results) = target(&client, 1)
        .attempts(NonZeroUsize::new(2).unwrap())
        .latest();

    let sending = async {
        for _ in 0..250 {
            sleep(Duration::from_millis(20)).await;
            updates.send(2);
        }
    };
    let result = tokio::select! {
        result = results.next() => result,
        () = sending => panic!("no timeout for the silent server after 5 seconds of updates"),
    };
    er_assert_err!(result.er_test()?);

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sends_without_receiver() -> ErTest {
    let (actor, app) = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let proxy = directory.path().join("proxy.sock");
    let listener = UnixListener::bind(&proxy)?;
    let disconnect = Arc::new(Notify::new());
    let stop = disconnect.clone();
    let forwarding = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut client, mut backend) = proxy_pair(&listener, &socket).await.er(())?;
            tokio::select! {
                copied = tokio::io::copy_bidirectional(&mut client, &mut backend) => {
                    copied.er(())?;
                }
                () = stop.notified() => {}
            }
        }
        ErOk::<_, ForwardErr>(())
    });

    let client =
        AktorClient::<State>::new(AktorAddress::from(&proxy), client_options()).er_test()?;
    let (updates, mut results) = increment(&client, 1)
        .attempts(NonZeroUsize::new(5).unwrap())
        .latest();
    results.next().await.er_test()?.er_test()??;

    drop(results);
    disconnect.notify_one();
    sleep(Duration::from_millis(50)).await;
    updates.send(10);
    timeout(Duration::from_secs(5), async {
        while read(&actor).await != 11 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;

    drop(updates);
    forwarding.await??;
    server.shutdown().await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn obsolete() -> ErTest {
    let (actor, app) = actor().await?;
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("power.sock");
    let proxy = directory.path().join("proxy.sock");
    let server = Server::listen(listen_address(&socket), &actor, limits())
        .await
        .er_test()?;
    let listener = UnixListener::bind(&proxy)?;
    let reply_ready = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let received = reply_ready.clone();
    let resume = release.clone();
    let forwarding = tokio::spawn(async move {
        let (client, backend) = proxy_pair(&listener, &socket).await.er(())?;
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
                let is_reply = matches!(answer, wire::Message::LatestAnswer { .. });
                if is_reply {
                    received.notify_one();
                    resume.notified().await;
                }
                wire::write(&mut replies, answer, wire::MAX_FRAME)
                    .await
                    .er::<ForwardErr>(())?;
                if is_reply {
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
    let client =
        AktorClient::<State>::new(AktorAddress::from(&proxy), client_options()).er_test()?;
    let (updates, mut results) = target(&client, 7).latest();
    timeout(Duration::from_secs(2), reply_ready.notified()).await?;
    updates.send(8);
    release.notify_one();
    let answer = timeout(Duration::from_secs(2), results.next()).await?;
    assert_eq!(answer.er_test()?.er_test()??, 8);

    drop((updates, results));
    server.shutdown().await?;
    stop_forwarding(forwarding).await?;
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn actor_shutdown() -> ErTest {
    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let mut running = slow(&actor);
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }

    let server = Server::listen(loopback(), &actor, limits())
        .await
        .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let (_updates, mut results) = target(&client, 9).latest();
    timeout(Duration::from_secs(2), results.seen(1)).await?;

    let closing = app.close_now();
    let handle = aktor::listener::Handle::from(Aktor::clone(&actor));
    timeout(Duration::from_secs(2), handle.wait_closing()).await?;
    release.notify_one();
    running.await;

    let (closed, output) = timeout(Duration::from_secs(2), async {
        tokio::join!(closing, results.next())
    })
    .await?;
    closed.er_test()?;
    assert_eq!(output.er_test()?.er_test()??, 9);
    assert!(results.next().await.is_none());

    if let Err(error) = server.shutdown().await {
        let closed = error.er_find::<ServerFailure>() == Some(&ServerFailure::ActorClosed);
        if !closed || error.sub.len() != 1 {
            return Err(error.into());
        }
    }

    Ok(())
}

#[tokio::test]
async fn shutdown() -> ErTest {
    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let server =
        Server::with_shutdown_timeout(loopback(), &actor, limits(), Duration::from_millis(30))
            .await
            .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let (updates, mut results) = slow(&client).latest();
    timeout(Duration::from_secs(2), entered.notified()).await?;

    let error = er_assert_err!(server.shutdown().await);
    assert!(
        error
            .er_find_all::<AktorClientFailure>()
            .any(|failure| matches!(
                failure,
                AktorClientFailure::Session {
                    cause: AktorRemoteCause::Timeout,
                    ..
                }
            ))
    );
    assert_eq!(
        er_assert_err!(results.next().await.er_test()?).0.outcome,
        AktorDeliveryOutcome::MayHaveRun
    );

    release.notify_one();
    drop((updates, results));
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn runtime() -> ErTest {
    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let unblock = Release(release);
    let server = Server::listen(loopback(), &actor, limits())
        .await
        .er_test()?;
    let address = server.address.clone();
    let (updates, mut results) = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let client = AktorClient::<State>::new(address, client_options()).unwrap();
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
    .await?;

    let answer = timeout(Duration::from_secs(2), results.next()).await?;
    let error = er_assert_err!(answer.er_test()?);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::MayHaveRun);

    drop(updates);
    server.shutdown().await?;
    drop(unblock);
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn rejected() -> ErTest {
    let (actor, app) = actor().await?;
    let (entered, release) = gates(&actor).await;
    let _unblock = Release(release.clone());
    let mut running = target(&actor, 1);
    tokio::select! {
        _ = entered.notified() => {},
        _ = &mut running => panic!("owner did not block"),
    }
    let server = Server::listen(
        loopback(),
        &actor,
        Limits {
            max_connections: NonZeroUsize::MIN,
            max_frame: 4096,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let (updates, mut results) = echo(&client, vec![1]).latest();
    timeout(Duration::from_secs(2), results.seen(1)).await?;
    let overflow = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let error = er_assert_err!(increment(&overflow, 100).await);
    assert_eq!(error.0.outcome, AktorDeliveryOutcome::NeverRan);

    updates.send(noise(8192));
    er_assert_err!(results.next().await.er_test()?, error if error.cause == AktorRemoteCause::Codec);

    timeout(Duration::from_secs(2), server.cancelled.notified()).await?;
    let next = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let mut reply = read(&next);
    tokio::select! {
        result = timeout(Duration::from_secs(2), server.pending.notified()) => result?,
        result = &mut reply => panic!("read completed while the actor was blocked: {result:?}"),
    }

    release.notify_one();
    running.await?;
    reply.await.er_test()?;

    drop((updates, results));
    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn draining_holds_slot() -> ErTest {
    use wire::Message;

    let (actor, app) = actor().await?;
    let server = Server::listen(
        loopback(),
        &actor,
        Limits {
            max_connections: NonZeroUsize::MIN,
            ..limits()
        },
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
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
    assert!(er_assert_err!(server.shutdown().await).er_contains::<AktorClientFailure>());
    app.close_now().await.er_test()?;

    Ok(())
}
