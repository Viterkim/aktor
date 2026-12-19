use super::*;
use er::*;
use tokio::{io::AsyncBufReadExt, net::UdpSocket};

#[tokio::test]
async fn packets() -> ErTest {
    let (actors, actor) = actor().await?;
    let server = Server::listen(
        Address::Udp("127.0.0.1:0".parse().er_test()?),
        &actor,
        limits(),
    )
    .await
    .er_test()?;
    let Address::Udp(address) = server.address else {
        panic!("not a UDP listener")
    };
    let front = UdpSocket::bind("127.0.0.1:0").await.er_test()?;
    let backend = UdpSocket::bind("127.0.0.1:0").await.er_test()?;
    backend.connect(address).await.er_test()?;
    let client = Client::<State>::new(
        Address::Udp(front.local_addr().er_test()?),
        client_options(),
    )
    .er_test()?;
    let relay = tokio::spawn(async move {
        let mut incoming = [0; 65536];
        let mut outgoing = [0; 65536];
        let mut peer = None;
        let mut held = None::<Vec<u8>>;
        let mut dropped = false;
        let mut dropped_fin = false;
        let mut tick = tokio::time::interval(Duration::from_millis(2));
        loop {
            tokio::select! {
                packet = front.recv_from(&mut incoming) => {
                    let (length, source) = packet.unwrap();
                    peer = Some(source);
                    let bytes = &incoming[..length];
                    if bytes.first().is_some_and(|byte| byte >> 4 == 0) {
                        if !dropped {
                            dropped = true;
                            continue;
                        }
                        if let Some(previous) = held.take() {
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

    let bytes = vec![17; 32768];
    let result = tokio::time::timeout(Duration::from_secs(5), echo(&client, bytes.clone()))
        .await
        .er_test()?
        .er_test()?;
    assert_eq!(result, bytes);
    assert_eq!(read(&actor).await.0, 1);

    let mut idle = client.inner.take_idle().er_test()?.er_test()?;
    server.shutdown().await.er_test()?;
    let rest = tokio::time::timeout(Duration::from_secs(1), idle.stream.fill_buf())
        .await
        .er_test()?
        .er_test()?;
    assert!(rest.is_empty());

    relay.abort();
    match relay.await {
        Err(error) if error.is_cancelled() => {}
        result => result.er_test()?,
    }

    actors.close_now().await;

    Ok(())
}
