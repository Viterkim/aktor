#[path = "../../../cli.rs"]
mod cli;

use aktor::{
    AktorApp, AktorAppSetup, AktorKind, AktorLimit, AktorNew, AktorProcess, AktorRole, AktorStart,
    aktor_app, aktor_start,
};
use aktor_remote::{AktorListenAddress, AktorListenOptions, listen};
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
struct ServeErr(&'static str);
async fn serve(app: &AktorApp, path: &str) -> ErResult<(), ServeErr> {
    let mut terminate = signal(SignalKind::terminate()).er("listen for SIGTERM")?;

    let power = AktorRole {
        role: PowerRemote,
        actor: AktorNew {
            name: "power".into(),
            kind: AktorKind::TokioThread,
            start: AktorStart::Ready(async || PowerManager::open()),
            end: PowerManager::close,
        },
    };
    let power = aktor_start(app, power).await.er("start power")?;

    let address = AktorListenAddress::Unix {
        path: path.into(),
        permissions: 0o600,
    };
    let socket = AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            runtime: Handle::current(),
        },
        start: AktorStart::Try(async move || {
            let options = AktorListenOptions {
                max_frame: aktor_remote::MAX_FRAME,
                max_connections: NonZeroUsize::new(32).unwrap(),
                io_timeout: Duration::from_secs(5),
                compress: false,
                on_client_error: |(_, report)| eprintln!("{report}"),
            };

            listen(address, &power, options).await
        }),
        end: (),
    };
    aktor_start(app, socket).await.er("open the socket")?;
    println!("power service listening on {path}");

    tokio::select! {
        stopped = tokio::signal::ctrl_c() => stopped.er("wait for ctrl c"),
        _ = terminate.recv() => Ok(()),
    }
}

async fn run() -> Result<(), Report> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/aktor-power.sock".into());

    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                eprintln!("{report}")
            }
        }),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::Exit,
    });

    let served = serve(&app, &path).await;
    app.close_with(served).await?;
    Ok(())
}
