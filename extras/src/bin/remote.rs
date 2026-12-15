use aktor::*;
use aktor_extras::{measure, one_core};
use aktor_remote::{
    Address, Client, ClientOptions, ListenAddress, ListenError, ServerOptions, UnixListenerOptions,
    listen,
};
use er::*;
use std::{
    hint::black_box,
    num::NonZeroUsize,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Handle};

const TIMEOUT: Duration = Duration::from_secs(5);
const FRAME: usize = 4 * 1024 * 1024;

#[aktor(remote)]
async fn echo(_: &(), bytes: Vec<u8>) -> Vec<u8> {
    bytes
}

fn socket(
    address: ListenAddress,
) -> impl AktorDefinition<AktorTask<Address>, ListenError, (Aktor<()>,), Address> {
    AktorNew {
        name: "socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: Handle::current(),
        },
        start: AktorStart::TryOpened(async move |echo: Aktor<()>| {
            let options = ServerOptions {
                max_frame: FRAME,
                max_connections: NonZeroUsize::MIN,
                io_timeout: TIMEOUT,
                on_client_error: |report| eprintln!("{report}"),
            };
            let address = listen(address, &echo, options).await?;

            Ok::<_, (ListenError, String)>(AktorReady {
                state: address.clone(),
                ready: address,
            })
        }),
        end: (),
    }
}

#[derive(Er)]
struct ClientErr;
fn client(address: Address) -> ErResult<Client<()>, ClientErr> {
    Client::new(
        address,
        ClientOptions {
            timeout: TIMEOUT,
            retry_delay: Duration::from_millis(100),
            max_frame: FRAME,
        },
    )
    .er(())
}

#[derive(Er)]
struct EchoErr;
async fn round(client: &Client<()>, input: &[u8], calls: u32) -> ErResult<Duration, EchoErr> {
    let mut bytes = input.to_vec();
    let start = Instant::now();

    for _ in 0..calls {
        bytes = echo(client, bytes).await.er(())?;
        black_box(&bytes);
    }

    let elapsed = start.elapsed();

    if bytes != input {
        er_bail!(());
    }

    Ok(elapsed)
}

fn main() -> ErMain {
    one_core().er(())?;
    let runtime = Builder::new_current_thread().enable_all().build().er(())?;
    let _entered = runtime.enter();
    let directory = tempfile::tempdir().er(())?;

    let (app, ((), tcp, unix)) = runtime
        .block_on(aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "echo".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || ()),
                    end: (),
                },
                socket(Address::Tcp(([127, 0, 0, 1], 0).into())),
                socket(Address::Unix(UnixListenerOptions {
                    path: directory.path().join("echo.sock"),
                    permissions: 0o600,
                })),
            ),
            on_close: |_| {},
            grace: AktorGrace {
                duration: TIMEOUT,
                process: AktorProcess::KeepRunning,
            },
        }))
        .er(())?;

    let network = client(tcp).er(())?;
    let local = client(unix).er(())?;
    let pattern: Vec<_> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    let cases = [
        ("TCP, 8 bytes", &network, &pattern[..8]),
        ("Unix socket, 8 bytes", &local, &pattern[..8]),
        ("TCP, 2 MiB", &network, &pattern[..]),
    ];

    let times = measure(&cases, |(_, client, input), n| {
        runtime.block_on(round(client, input, n))
    });

    let names = cases.map(|(name, _, _)| name);

    drop((network, local));
    let closed = runtime.block_on(app.close_now()).into_result();
    let (times, _) = er_all!((), [times, closed])?;

    let mut rows: Vec<_> = names.into_iter().zip(times).collect();
    rows.sort_by(|a, b| a.1.total_cmp(&b.1));

    println!("aktor-remote round trips\n");

    for (name, nanos) in rows {
        if nanos < 1e6 {
            println!("{name:21} {:7.1} µs", nanos / 1000.0);
        } else {
            println!("{name:21} {:7.1} ms", nanos / 1e6);
        }
    }

    Ok(())
}
