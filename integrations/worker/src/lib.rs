#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(feature = "page", feature = "worker")
))]
mod browser;
#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(feature = "page", feature = "worker")
))]
mod group;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
mod panic;
#[cfg(any(not(target_family = "wasm"), feature = "page", feature = "worker"))]
pub mod preferences;
#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(feature = "page", feature = "worker")
))]
mod remote;
#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(feature = "page", feature = "worker")
))]
mod secrets;
#[cfg(all(feature = "page", target_family = "wasm", target_os = "unknown"))]
mod setup;
#[cfg(all(feature = "page", target_family = "wasm", target_os = "unknown"))]
#[path = "../../squares/host.rs"]
mod squares;

#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(feature = "page", feature = "worker")
))]
use aktor::*;

#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(feature = "page", feature = "worker")
))]
fn worker_setup<S: AktorWebWorkerContract>(
    name: &str,
    program: &str,
    config: S::Config,
) -> AktorWebWorkerNew<S> {
    AktorWebWorkerNew {
        name: name.into(),
        program: program.into(),
        config,
    }
}

#[cfg(all(feature = "page", target_family = "wasm", target_os = "unknown"))]
fn page_app(grace: std::time::Duration) -> AktorApp {
    aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    })
}

#[cfg(all(feature = "page", target_family = "wasm", target_os = "unknown"))]
async fn open_worker<T: AktorMainGiven, E>(
    worker: impl AktorTryDefinition<T, E>,
    grace: std::time::Duration,
) -> Result<(T, AktorApp), (AktorStartError<E>, String)> {
    let app = page_app(grace);
    let worker = aktor_start(&app, worker).await?;

    Ok((worker, app))
}

#[cfg(test)]
mod tests {
    use super::preferences::{OpenConfig, StorageError, close, open, read::read, write::write};
    use aktor::{
        AktorAppSetup, AktorKind, AktorLimit, AktorNew, AktorProcess, AktorStart, aktor_app,
        aktor_start,
    };
    use er::*;
    use std::time::Duration;

    #[tokio::test]
    async fn preferences() -> ErTest {
        let config = OpenConfig {
            file: ":memory:".into(),
        };
        let database = AktorNew {
            name: "preferences".into(),
            kind: AktorKind::TokioThread,
            start: AktorStart::TryOpened(async move || open(config).await),
            end: close,
        };
        let app = aktor_app(AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        });
        let (db, _) = aktor_start(&app, database).await.er_test()?;

        write(&db, "volume".into(), "0.7".into()).await.er_test()?;
        assert_eq!(read(&db, "volume".into()).await.er_test()?, "0.7");
        er_assert_err!(read(&db, "absent".into()).await, StorageError::Missing(key) if key == "absent");

        app.close_now().await.er_test()?;
        Ok(())
    }
}
