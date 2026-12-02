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

#[tokio::main]
async fn main() -> ErMain {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "aktor.log".into());

    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "log".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Try(async move || open_log(&path)),
            end: sync_log,
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: async |_| println!("application cleanup finished"),
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er(())?;

    tokio::select! {
        logged = log_until_stop(&started) => {
            started.close_now();
            let closed = started.wait_until_closed().await;
            er_all!((), [logged, closed.into_result()])?;
        }
        report = started.wait_until_closed() => report.into_result().er(())?,
    }

    Ok(())
}
