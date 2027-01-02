#![cfg(not(target_family = "wasm"))]

#[path = "../support/call.rs"]
mod closure;
mod ownership;
mod startup;
#[path = "../support/mod.rs"]
pub mod support;
mod watchdog;

use aktor::*;
use closure::call;
use er::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::{start, test_app};
#[cfg(feature = "testing")]
use tokio::sync::Notify;

#[tokio::test]
async fn close_with() {
    #[derive(Er)]
    struct AppErr(&'static str);

    let app = test_app(Duration::from_secs(1));
    let error = er_new!(AppErr::new("disk full"));
    let report = app.close_with(Err::<(), _>(error)).await.unwrap_err().1;

    assert!(report.contains("disk full"), "{report}");
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn stop_failure() -> ErTest {
    let (actor, app) = start(AktorNew {
        name: "late failure".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 0usize),
        end: |_| (),
    })
    .await
    .unwrap();

    let kill = app.clone();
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
        call(&actor, async move |_| {
            task_entered.notify_one();
            task_proceed.notified().await;
            panic!("crashed after the killswitch");
        })
        .push(),
    );
    let result = app.closed().await.unwrap_err().1;

    trigger.await.er_test()?;
    assert!(result.contains("crashed after the killswitch"), "{result}");

    Ok(())
}

#[tokio::test]
async fn close_deadline() -> ErTest {
    let actor = AktorNew {
        name: "writer".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let app = test_app(Duration::ZERO);
    let writer = aktor_start(&app, actor).await.er_test()?;

    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let hang = async move |_: &mut ()| {
        entered.send(()).unwrap();
        let _ = blocked.recv();
    };
    drop(call(&writer, hang).push());
    running.await?;

    let (error, report) = app.close_now().await.unwrap_err();
    drop(release);
    assert_eq!(error.still_running, ["writer"], "{report}");
    Ok(())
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

    let (actor, app) = start(AktorNew {
        name: "latest search".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || 0u32),
        end: |_| (),
    })
    .await
    .unwrap();
    let wake = Arc::new(HoldWake {
        entered: Notify::new(),
        released: std::sync::Mutex::new(false),
        resume: std::sync::Condvar::new(),
    });

    let resume = ResumeWake(wake.clone());
    {
        let release = Arc::new(Notify::new());
        let inside = release.clone();
        let (sender, mut results) = actor.session(
            AktorOperation {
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
    let result = app.closed().await.unwrap_err().1;

    assert!(result.contains("search handler exploded"), "{result}");

    Ok(())
}
