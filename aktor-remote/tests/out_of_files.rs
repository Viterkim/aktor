#![cfg(all(unix, feature = "server"))]

//! Keep this test in its own process. It sets the open file limit to 0.

use aktor::*;
use aktor_remote::{
    AktorAddress, AktorClient, AktorClientOptions, AktorListenAddress, AktorListenOptions, listen,
};
use er::*;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use std::{num::NonZeroUsize, os::unix::net::UnixStream, time::Duration};

#[aktor(remote)]
async fn add(count: &mut u32, by: u32) -> u32 {
    *count += by;
    *count
}

#[derive(Er)]
struct BootErr;

#[tokio::test]
async fn out_of_files() -> ErTest {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("count.sock");
    let address = AktorListenAddress::Unix {
        path: path.clone(),
        permissions: 0o600,
    };

    let counter = AktorNew {
        name: "counter".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 0_u32),
        end: (),
    };
    let socket = AktorNew {
        name: "socket".into(),
        kind: AktorKind::TokioTask {
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Try(async move |counter: Aktor<u32>| {
            let options = AktorListenOptions {
                max_frame: aktor_remote::MAX_FRAME,
                compress: false,
                max_connections: NonZeroUsize::new(4).unwrap(),
                io_timeout: Duration::from_secs(5),
                on_client_error: |_| {},
            };
            listen(address, &counter, options).await
        }),
        end: (),
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<(), BootErr> {
            let counter = app.start(counter, ()).await;
            app.start(socket, &counter).await.er(())?;

            Ok(())
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er_test()?;

    let pending = UnixStream::connect(&path)?;
    let original = getrlimit(Resource::Nofile);
    let exhausted = Rlimit {
        current: Some(0),
        maximum: original.maximum,
    };

    setrlimit(Resource::Nofile, exhausted)?;
    tokio::time::sleep(Duration::from_millis(120)).await;
    setrlimit(Resource::Nofile, original)?;
    drop(pending);

    let client = AktorClient::<u32>::new(
        AktorAddress::Unix(path),
        AktorClientOptions {
            timeout: Duration::from_secs(5),
            retry_delay: Duration::from_millis(100),
            max_frame: aktor_remote::MAX_FRAME,
            compress: false,
            max_idle: 0,
        },
    )
    .er_test()?;
    add(&client, 2).await.er_test()?;

    let (_, report) = er_assert_err!(app.close_now().await);
    assert_eq!(report.matches("OutOfResources").count(), 1, "{report}");
    Ok(())
}
