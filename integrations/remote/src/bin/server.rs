#[path = "../../../cli.rs"]
mod cli;

use aktor::{
    Aktor, AktorGrace, AktorKind, AktorNew, AktorProcess, AktorRole, AktorSetup, AktorStart,
    AktorStuck, aktor_start,
};
use aktor_remote::{Address, ServerOptions, UnixListenerOptions, listen};
use cli::Report;
use power_api::{PowerManager, PowerRemote};
use std::{num::NonZeroUsize, process::ExitCode, time::Duration};
use tokio::{
    runtime::Handle,
    signal::unix::{SignalKind, signal},
};

#[tokio::main]
async fn main() -> ExitCode {
    cli::exit(run().await)
}

async fn run() -> Result<(), Report> {
    let mut terminate = signal(SignalKind::terminate())?;
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/aktor-power.sock".into());
    let socket = Address::Unix(UnixListenerOptions {
        path: path.as_str().into(),
        permissions: 0o600,
    });

    let (app, _) = aktor_start(AktorSetup {
        actors: (
            AktorRole {
                role: PowerRemote,
                actor: AktorNew {
                    name: "power".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || PowerManager::open()),
                    end: async |power: PowerManager| power.close(),
                },
            },
            AktorNew {
                name: "power socket".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: Handle::current(),
                },
                start: AktorStart::Try(async move |power: Aktor<PowerManager, PowerRemote>| {
                    listen(
                        socket,
                        &power,
                        ServerOptions {
                            max_frame: 4 * 1024 * 1024,
                            max_connections: NonZeroUsize::new(32).unwrap(),
                            io_timeout: Duration::from_secs(5),
                            on_client_error: |report| eprintln!("{report}"),
                        },
                    )
                    .await
                }),
                end: (),
            },
        ),
        on_close: |report| {
            if report.failed() {
                eprintln!("{report}");
            }
        },
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::End,
        },
    })
    .await?;
    println!("power service listening on {path}");

    let stopped = tokio::select! {
        stopped = tokio::signal::ctrl_c() => stopped,
        _ = terminate.recv() => Ok(()),
    };

    app.close_with(stopped).await;
    Ok(())
}
