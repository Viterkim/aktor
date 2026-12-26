use super::*;
use er::*;
use tokio::{io::AsyncBufReadExt, net::UdpSocket};

#[tokio::test]
async fn packets() -> ErTest {
    let actor = actor().await?;
    let server = Server::listen(
        AktorListenAddress::Utp(([127, 0, 0, 1], 0).into()),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let AktorAddress::Utp(address) = server.address else {
        panic!("not a UDP listener")
    };
    let front = UdpSocket::bind("127.0.0.1:0").await?;
    let backend = UdpSocket::bind("127.0.0.1:0").await?;
    backend.connect(address).await?;
    let client =
        AktorClient::<State>::new(AktorAddress::Utp(front.local_addr()?), client_options())
            .er_test()?;
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let relay = tokio::spawn(async move {
        let mut incoming = [0; 65536];
        let mut outgoing = [0; 65536];
        let mut peer = None;
        let mut held = None::<Vec<u8>>;
        let mut dropped = false;
        let mut reordered = false;
        let mut dropped_syn = false;
        let mut dropped_fin = false;
        let mut tick = tokio::time::interval(Duration::from_millis(2));
        loop {
            tokio::select! {
                _ = &mut stopped => return [dropped_syn, dropped, reordered, dropped_fin],
                packet = front.recv_from(&mut incoming) => {
                    let (length, source) = packet.unwrap();
                    peer = Some(source);
                    let bytes = &incoming[..length];
                    if !dropped_syn && bytes.first().is_some_and(|byte| byte >> 4 == 4) {
                        dropped_syn = true;
                        continue;
                    }

                    if bytes.first().is_some_and(|byte| byte >> 4 == 0) {
                        if !dropped {
                            dropped = true;
                            continue;
                        }
                        if let Some(previous) = held.take() {
                            reordered = true;
                            backend.send(bytes).await.unwrap();
                            backend.send(bytes).await.unwrap();
                            backend.send(&previous).await.unwrap();
                            backend.send(&previous).await.unwrap();
                        } else {
                            held = Some(bytes.to_vec());
                        }
                    } else {
                        backend.send(bytes).await.unwrap();
                    }
                }
                packet = backend.recv(&mut outgoing) => {
                    let length = packet.unwrap();
                    if !dropped_fin && outgoing[0] >> 4 == 1 {
                        dropped_fin = true;
                        continue;
                    }

                    if let Some(peer) = peer {
                        front.send_to(&outgoing[..length], peer).await.unwrap();
                    }
                }
                _ = tick.tick() => {
                    if let Some(bytes) = held.take() {
                        backend.send(&bytes).await.unwrap();
                        backend.send(&bytes).await.unwrap();
                    }
                }
            }
        }
    });

    let bytes = noise(32768);
    let result = tokio::time::timeout(Duration::from_secs(5), echo(&client, bytes.clone()))
        .await?
        .er_test()?;
    assert_eq!(result, bytes);
    assert_eq!(read(&actor).await, 1);

    let mut idle = client.inner.take_idle()?.er_test()?;
    server.shutdown().await?;
    let rest = tokio::time::timeout(Duration::from_secs(1), idle.stream.fill_buf()).await??;
    assert!(rest.is_empty());

    drop(stop);
    assert_eq!(relay.await?, [true; 4]);
    actor.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn slow_connect() -> ErTest {
    let actor = actor().await?;
    let server = Server::listen(
        AktorListenAddress::Utp(([127, 0, 0, 1], 0).into()),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let AktorAddress::Utp(address) = server.address else {
        panic!("not a UDP listener")
    };
    let front = UdpSocket::bind("127.0.0.1:0").await?;
    let backend = UdpSocket::bind("127.0.0.1:0").await?;
    backend.connect(address).await?;
    let client =
        AktorClient::<State>::new(AktorAddress::Utp(front.local_addr()?), client_options())
            .er_test()?;

    let (connecting, mut connects) = tokio::sync::mpsc::unbounded_channel();
    let relay = tokio::spawn(async move {
        let mut incoming = [0; 2048];
        let mut outgoing = [0; 2048];
        let mut peer = None;

        // The server gives up on a client after a second without an answer.
        let quiet_until = tokio::time::Instant::now() + Duration::from_millis(1300);

        loop {
            tokio::select! {
                packet = front.recv_from(&mut incoming) => {
                    let (length, source) = packet.unwrap();
                    peer = Some(source);
                    let bytes = &incoming[..length];
                    if bytes[0] >> 4 == 4 {
                        connecting.send(bytes.to_vec()).unwrap();
                    }

                    backend.send(bytes).await.unwrap();
                }
                packet = backend.recv(&mut outgoing) => {
                    let length = packet.unwrap();
                    if let Some(peer) = peer && tokio::time::Instant::now() > quiet_until {
                        front.send_to(&outgoing[..length], peer).await.unwrap();
                    }
                }
            }
        }
    });

    read(&client).await.er_test()?;
    let first = connects.recv().await.er_test()?;
    while let Ok(again) = connects.try_recv() {
        assert_eq!(again, first, "the server sees another client");
    }

    relay.abort();
    server.shutdown().await?;
    actor.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn quiet_latest() -> ErTest {
    let actor = actor().await?;
    let server = Server::listen(
        AktorListenAddress::Utp(([127, 0, 0, 1], 0).into()),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;

    let (_, release) = gates(&actor).await;

    // The answer must not come with the update's ACK, that stops uTP's timer.
    let (updates, mut results) = target(&client, 1).latest();
    tokio::time::timeout(Duration::from_secs(2), results.seen(1)).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    release.notify_one();
    results.next().await.er_test()?.er_test()??;

    tokio::time::sleep(crate::udp::GONE + Duration::from_secs(1)).await;
    updates.send(3);
    assert_eq!(results.next().await.er_test()?.er_test()??, 3);

    drop((updates, results));
    server.shutdown().await?;
    actor.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn quiet_client() -> ErTest {
    let actor = actor().await?;
    let mut limits = limits();
    limits.max_connections = NonZeroUsize::MIN;
    let server = Server::listen(
        AktorListenAddress::Utp(([127, 0, 0, 1], 0).into()),
        &actor,
        limits,
    )
    .await
    .er_test()?;
    let quiet = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    read(&quiet).await.er_test()?;

    let next = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let attempts = NonZeroUsize::new(50).er_test()?;
    read(&next).attempts(attempts).await.er_test()?;

    actor.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn slow_call() -> ErTest {
    let actor = actor().await?;
    let server = Server::listen(
        AktorListenAddress::Utp(([127, 0, 0, 1], 0).into()),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let client = AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
    let (_, release) = gates(&actor).await;

    // The next call must not carry the first answer's ACK, that stops uTP's timer.
    read(&client).await.er_test()?;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let finish = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        release.notify_one();
    };
    let (answer, ()) = tokio::join!(slow(&client), finish);

    assert_eq!(answer.er_test()?, 999);
    server.shutdown().await?;
    actor.close_now().await.er_test()?;
    Ok(())
}

#[test]
fn runtime_gone() -> ErTest {
    let any = ([127, 0, 0, 1], 0).into();

    for address in [AktorListenAddress::Tcp(any), AktorListenAddress::Utp(any)] {
        let runtime = tokio::runtime::Runtime::new()?;
        let (actor, server, client) = runtime.block_on(async {
            let actor = actor().await?;
            let server = Server::listen(address, &actor, limits()).await.er_test()?;
            let client =
                AktorClient::<State>::new(server.address.clone(), client_options()).er_test()?;
            ErTest::Ok((actor, server, client))
        })?;

        let first = tokio::runtime::Runtime::new()?;
        first.block_on(read(&client)).er_test()?;
        drop(first);

        runtime.block_on(read(&client)).er_test()?;
        runtime.block_on(server.shutdown())?;
        runtime.block_on(actor.close_now()).er_test()?;
    }
    Ok(())
}
