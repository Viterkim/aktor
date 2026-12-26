use aktor::*;
use aktor_extras::{measure, one_core};
use aktor_remote::{
    AktorAddress, AktorClient, AktorClientOptions, AktorListenAddress, AktorListenError,
    AktorListenOptions, listen,
};
use er::*;
use std::{
    hint::black_box,
    num::NonZeroUsize,
    path::Path,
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
    address: AktorListenAddress,
) -> impl AktorTryDefinition<(AktorOnTask<AktorAddress>, AktorAddress), AktorListenError, Aktor<()>>
{
    AktorNew {
        name: "socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: Handle::current(),
        },
        start: AktorStart::TryOpened(async move |echo: Aktor<()>| {
            let options = AktorListenOptions {
                max_frame: FRAME,
                max_connections: NonZeroUsize::MIN,
                io_timeout: TIMEOUT,
                compress: false,
                on_client_error: |(_, report)| eprintln!("{report}"),
            };
            let address = listen(address, &echo, options).await?;

            Ok::<_, (AktorListenError, String)>(AktorOpened {
                state: address.clone(),
                opened: address,
            })
        }),
        end: (),
    }
}

struct Addresses {
    tcp: AktorAddress,
    unix: AktorAddress,
}

#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorMainStarting, folder: &Path) -> ErResult<Addresses, BootErr> {
    let echo = AktorNew {
        name: "echo".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let echo = app.start(echo, ()).await;

    let tcp = socket(AktorListenAddress::Tcp(([127, 0, 0, 1], 0).into()));
    let (_, tcp) = app.start(tcp, &echo).await.er("listen on TCP")?;

    let unix = socket(AktorListenAddress::Unix {
        path: folder.join("echo.sock"),
        permissions: 0o600,
    });
    let (_, unix) = app.start(unix, &echo).await.er("listen on Unix")?;

    Ok(Addresses { tcp, unix })
}

#[derive(Er)]
struct ClientErr;
fn client(address: AktorAddress) -> ErResult<AktorClient<()>, ClientErr> {
    AktorClient::new(
        address,
        AktorClientOptions {
            timeout: TIMEOUT,
            retry_delay: Duration::from_millis(100),
            max_idle: 1,
            compress: false,
            max_frame: FRAME,
        },
    )
    .er(())
}

#[derive(Er)]
struct EchoErr;
async fn round(client: &AktorClient<()>, input: &[u8], calls: u32) -> ErResult<Duration, EchoErr> {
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

    let app = runtime
        .block_on(aktor_main(AktorMainSetup {
            start: async |app| boot(app, directory.path()).await,
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: TIMEOUT,
            process: AktorProcess::KeepRunning,
        }))
        .er(())?;

    let network = client(app.tcp.clone()).er(())?;
    let local = client(app.unix.clone()).er(())?;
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
    let closed = runtime.block_on(app.close_now());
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
