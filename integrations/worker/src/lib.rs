#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn worker_setup<C: aktor::AktorWorkerContract>(
    name: &str,
    program: &str,
    config: C::Config,
    options: aktor::AktorWorkerOptions,
) -> aktor::AktorWorkerNew<C> {
    aktor::AktorWorkerNew {
        name: name.into(),
        program: program.into(),
        stuck: aktor::AktorStuck::Kill,
        config,
        options,
    }
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn options() -> aktor::AktorWorkerOptions {
    aktor::AktorWorkerOptions {
        max_outstanding_calls: 32,
        max_outstanding_bytes: 4 * 1024 * 1024,
    }
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
async fn open_worker<C: aktor::AktorWorkerContract>(
    worker: aktor::AktorWorkerNew<C>,
    grace: std::time::Duration,
    on_close: impl FnOnce(aktor::AktorShutdownReport) + 'static,
) -> Result<aktor::AktorMain<aktor::AktorWorker<C>>, (aktor::AktorStartError<C::StartError>, String)>
{
    aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| {
            app.start(worker.opened(), ())
                .await
                .map(|(worker, _)| worker)
        },
        on_close,
        grace,
    })
    .await
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
mod browser;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
mod group;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
mod panic;
pub mod preferences;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
mod remote;
#[cfg(all(feature = "page", target_family = "wasm", target_os = "unknown"))]
mod setup;

#[cfg(test)]
mod tests {
    use super::preferences::{StorageError, read::read, write::write};
    use aktor::{
        AktorGrace, AktorKind, AktorMainSetup, AktorNew, AktorProcess, AktorStart, AktorStuck,
        aktor_main,
    };
    use er::*;
    use rusqlite::Connection;
    use std::time::Duration;

    #[tokio::test]
    async fn preferences() -> ErTest {
        #[derive(Er)]
        struct OpenErr;

        let start = async || -> Result<_, (OpenErr, String)> {
            let db = Connection::open_in_memory().er(())?;

            db.execute(
                "CREATE TABLE preferences(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
                [],
            )
            .er(())?;

            Ok(db)
        };
        #[derive(Er)]
        struct CloseErr;
        let preferences = AktorNew {
            name: "preferences".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Try(start),
            end: async |db: Connection| -> Result<(), (CloseErr, String)> {
                if let Err((_, error)) = db.close() {
                    er_bail!((), error);
                }

                Ok(())
            },
        };

        let db = aktor_main(AktorMainSetup {
            start: async |app| app.start(preferences, ()).await,
            on_close: |_| {},
            grace: AktorGrace {
                duration: Duration::from_secs(5),
                process: AktorProcess::KeepRunning,
            },
        })
        .await
        .er_test()?;

        write(&db, "volume".into(), "0.7".into()).await.er_test()?;
        assert_eq!(read(&db, "volume".into()).await.er_test()?, "0.7");
        er_assert_err!(read(&db, "absent".into()).await, StorageError::Missing(key) if key == "absent");

        db.close_now().await.into_result().er_test()?;
        Ok(())
    }
}

#[cfg(all(feature = "wrong-role", target_family = "wasm", target_os = "unknown"))]
mod wrong_role {
    use aktor::*;

    struct Database;
    struct Session;

    impl AktorWorkerContract for Session {
        type State = u32;
        type Role = Session;
        type Config = ();
        type Ready = ();
        type StartError = ();
    }

    #[aktor(role = Database)]
    async fn read(state: &u32) -> u32 {
        *state
    }

    async fn mismatched() {
        let session = crate::worker_setup::<Session>("session", "session.js", (), crate::options());
        let worker = crate::open_worker(session, std::time::Duration::from_secs(1), |_| {})
            .await
            .unwrap();

        read(&worker).await;
    }
}
