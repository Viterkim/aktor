#[path = "../../../cli.rs"]
mod cli;
#[path = "../../../squares/host.rs"]
mod squares;

#[cfg(not(feature = "tokio"))]
use aktor::AktorKind::StdThread as MeterKind;
#[cfg(feature = "tokio")]
use aktor::AktorKind::TokioThread as MeterKind;
use aktor::*;
use er::*;
use std::{process::ExitCode, time::Duration};

fn settings() -> AktorAppSetup {
    AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    }
}

#[cfg(not(feature = "tokio"))]
fn main() -> ExitCode {
    let app = aktor_app(settings());
    cli::exit(aktor_block_on(squares::start(app)).er_split_with(cli::Report::from))
}

#[cfg(feature = "tokio")]
#[tokio::main]
async fn main() -> ExitCode {
    let runtime = AktorRuntime::Tokio(tokio::runtime::Handle::current());
    let app = aktor_app_on(runtime, settings());
    cli::exit(squares::start(app).await.er_split_with(cli::Report::from))
}
