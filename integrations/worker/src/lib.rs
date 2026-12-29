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
async fn open_worker<T: AktorMainGiven + 'static, E: 'static>(
    worker: impl AktorTryDefinition<T, E>,
    grace: std::time::Duration,
    on_close: impl FnOnce(AktorClosed) + 'static,
) -> Result<AktorMain<T>, (AktorStartError<E>, String)> {
    aktor_main(AktorMainSetup {
        start: async |app| app.start(worker, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(on_close),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::preferences::{OpenConfig, StorageError, close, open, read::read, write::write};
    use aktor::{
        AktorKind, AktorLimit, AktorMainSetup, AktorNew, AktorProcess, AktorStart, aktor_main,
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
        let app = aktor_main(AktorMainSetup {
            start: async |app| app.start(database, ()).await,
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        })
        .await
        .er_test()?;

        let (db, _) = &*app;

        write(db, "volume".into(), "0.7".into()).await.er_test()?;
        assert_eq!(read(db, "volume".into()).await.er_test()?, "0.7");
        er_assert_err!(read(db, "absent".into()).await, StorageError::Missing(key) if key == "absent");

        app.close_now().await.er_test()?;
        Ok(())
    }
}
