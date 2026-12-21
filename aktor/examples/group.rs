use aktor::*;
use er::*;
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::PathBuf,
    time::Duration,
};

#[derive(Er)]
pub struct AppendErr;
#[aktor]
async fn append(file: &mut File, text: String) -> ErResult<(), AppendErr> {
    writeln!(file, "{text}").er(())
}

#[derive(Er)]
pub struct OpenErr {
    pub path: PathBuf,
}
fn open_log(path: &str) -> Result<File, (OpenErr, String)> {
    Ok(OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)
        .er(path)?)
}

#[derive(Er)]
pub struct SyncErr;
fn sync_log(file: File) -> Result<(), (SyncErr, String)> {
    file.sync_all().er(())?;
    Ok(())
}

#[derive(Er)]
pub struct LogUntilStopErr;
async fn log_until_stop(log: &Aktor<File>) -> ErResult<(), LogUntilStopErr> {
    append(log, "application started".into()).await.er(())?;

    tokio::signal::ctrl_c().await.er(())
}

#[derive(Er)]
pub struct BootErr;
async fn boot(app: &AktorMainStarting) -> ErResult<Aktor<File>, BootErr> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "aktor.log".into());

    let log = AktorNew {
        name: "log".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Try(async move || open_log(&path)),
        end: sync_log,
    };
    app.start(log, ()).await.er(())
}

#[tokio::main]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
        start: boot,
        on_close: async |_| println!("application cleanup finished"),
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er(())?;

    tokio::select! {
        logged = log_until_stop(&app) => {
            let closed = app.close_now().await;
            er_all!((), [logged, closed.into_result()])?;
        }
        report = app.wait_until_closed() => report.into_result().er(())?,
    }

    Ok(())
}
