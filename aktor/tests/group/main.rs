#![cfg(not(target_family = "wasm"))]

#[path = "../support/call.rs"]
mod closure;
mod ownership;
mod startup;
mod watchdog;
use aktor::{
    AktorGrace, AktorKind, AktorMainSetup, AktorNew, AktorOnClose, AktorStuck, aktor_main,
};
use closure::call;
use er::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
#[cfg(feature = "testing")]
use tokio::sync::Notify;

#[path = "../support/mod.rs"]
pub mod support;

async fn start<S>(
    actor: impl aktor::AktorDefinition<aktor::Aktor<S>>,
) -> aktor::AktorMain<aktor::Aktor<S>> {
    aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn close_with() {
    #[derive(Er)]
    struct AppErr(&'static str);

    let app = support::runner_app().await;
    let error = er_new!(AppErr::new("disk full"));
    let report = app.close_with(Err::<(), _>(error)).await.unwrap_err().1;

    assert!(report.to_string().contains("disk full"), "{report}");
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn stop_failure() -> ErTest {
    let started = start(AktorNew {
        name: "late failure".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || 0usize),
        end: |_| (),
    })
    .await;
    let kill = started.clone();
    let entered = Arc::new(Notify::new());
    let proceed = Arc::new(Notify::new());
    let task_entered = entered.clone();
    let task_proceed = proceed.clone();
    let trigger = tokio::spawn(async move {
        entered.notified().await;
        kill.close_now();
        kill.close_now();
        proceed.notify_one();
    });

    drop(
        call(&started, async move |_| {
            task_entered.notify_one();
            task_proceed.notified().await;
            panic!("crashed after the killswitch");
        })
        .push(),
    );
    let result = started.closed().await.unwrap_err().1;

    trigger.await.er_test()?;
    assert!(result.contains("crashed after the killswitch"), "{result}");

    Ok(())
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn hung_call_still_gets_its_end() -> ErTest {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::process::run_process("hung_call_still_gets_its_end", "hung call");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stdout.contains("end ran: true"), "{stdout}");
        return Ok(());
    }

    let ended = Arc::new(AtomicBool::new(false));
    let ending = ended.clone();
    let actor = AktorNew {
        name: "hung call".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || ()),
        end: move |()| ending.store(true, Ordering::SeqCst),
    };
    let app = aktor_main(AktorMainSetup {
        start: async |app| app.start(actor, ()).await,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |_| println!("end ran: {}", ended.load(Ordering::SeqCst))),
        grace: Duration::from_millis(300),
        process: aktor::AktorProcess::Exit,
    })
    .await
    .er_test()?;

    let entered = Arc::new(Notify::new());
    let inside = entered.clone();
    let hang = async move |_: &mut ()| {
        inside.notify_one();
        core::future::pending::<()>().await;
    };
    drop(call(&app, hang).push());
    entered.notified().await;

    drop(app.close_now().await);
    panic!("the close wait returned before the process exited");
}

#[cfg(feature = "testing")]
struct HoldWake {
    entered: Notify,
    released: std::sync::Mutex<bool>,
    resume: std::sync::Condvar,
}

#[cfg(feature = "testing")]
impl std::task::Wake for HoldWake {
    fn wake(self: Arc<Self>) {
        self.entered.notify_one();

        let mut released = self.released.lock().unwrap();

        while !*released {
            released = self.resume.wait(released).unwrap();
        }
    }
}

#[cfg(feature = "testing")]
struct ResumeWake(Arc<HoldWake>);

#[cfg(feature = "testing")]
impl Drop for ResumeWake {
    fn drop(&mut self) {
        *self.0.released.lock().unwrap() = true;
        self.0.resume.notify_one();
    }
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn latest_failure() -> ErTest {
    use aktor::latest::{SendLatest, Session};
    use std::{
        future::Future,
        task::{Context, Waker},
    };

    let started = start(AktorNew {
        name: "latest search".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: aktor::AktorStart::Ready(async || 0u32),
        end: |_| (),
    })
    .await;
    let wake = Arc::new(HoldWake {
        entered: Notify::new(),
        released: std::sync::Mutex::new(false),
        resume: std::sync::Condvar::new(),
    });

    let resume = ResumeWake(wake.clone());
    {
        let release = Arc::new(Notify::new());
        let inside = release.clone();
        let (sender, mut results) = started.session(
            aktor::AktorOperation {
                name: "failing search",
                caller: std::panic::Location::caller(),
            },
            async move |_: &mut u32, ()| {
                inside.notified().await;
                panic!("search handler exploded");
            },
        );

        sender.send(());

        let waker = Waker::from(wake.clone());
        let next = results.next();

        tokio::pin!(next);
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        release.notify_one();
        wake.entered.notified().await;

        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        drop(resume);
    }
    let result = started.closed().await.unwrap_err().1;

    assert!(result.contains("search handler exploded"), "{result}");

    Ok(())
}
