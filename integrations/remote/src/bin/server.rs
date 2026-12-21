#[path = "../../../cli.rs"]
mod cli;

use aktor::{
    Aktor, AktorGrace, AktorKind, AktorMainSetup, AktorMainStarting, AktorNew, AktorProcess,
    AktorRole, AktorStart, AktorStuck, aktor_main,
};
use aktor_remote::{Address, ServerOptions, UnixListenerOptions, listen};
use cli::Report;
use er::*;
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

#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorMainStarting, path: &str) -> ErResult<(), BootErr> {
    let power = AktorRole {
        role: PowerRemote,
        actor: AktorNew {
            name: "power".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || PowerManager::open()),
            end: async |power: PowerManager| power.close(),
        },
    };
    let power = app.start(power, ()).await;

    let address = Address::Unix(UnixListenerOptions {
        path: path.into(),
        permissions: 0o600,
    });
    let socket = AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: Handle::current(),
        },
        start: AktorStart::Try(async move |power: Aktor<PowerManager, PowerRemote>| {
            let options = ServerOptions {
                max_frame: 4 * 1024 * 1024,
                max_connections: NonZeroUsize::new(32).unwrap(),
                io_timeout: Duration::from_secs(5),
                on_client_error: |report| eprintln!("{report}"),
            };

            listen(address, &power, options).await
        }),
        end: (),
    };
    app.start(socket, &power).await.er("open the socket")?;

    Ok(())
}

async fn run() -> Result<(), Report> {
    let mut terminate = signal(SignalKind::terminate())?;
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/aktor-power.sock".into());

    let app = aktor_main(AktorMainSetup {
        start: async |app| boot(app, &path).await,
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
