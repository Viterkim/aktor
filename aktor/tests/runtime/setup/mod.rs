use er::*;
#[cfg(feature = "local")]
mod drivers;
mod intervals;
#[cfg(feature = "local")]
mod lifecycle;
#[cfg(feature = "local")]
#[path = "../../support/local_group.rs"]
pub mod manual;
mod panics;
mod startup;
mod turns;

#[cfg(feature = "local")]
use super::{local_call, local_setup};
use super::{main_setup, runner_setup, support};
#[cfg(feature = "local")]
use aktor::call::PushRequest;
use aktor::*;
use futures_util::FutureExt;
use std::{
    cell::Cell,
    rc::Rc,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

struct Counter(Rc<Cell<u32>>);

#[test]
fn dropped_runtime() -> ErTest {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .er_test()?;
    let (entered, running) = tokio::sync::oneshot::channel();
    let actor = AktorNew {
        name: "caller task".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: runtime.handle().clone(),
        },
        start: AktorStart::Ready(async || ()),
        end: async move |()| {
            entered.send(()).unwrap();
            core::future::pending::<()>().await
        },
    };

    let app = aktor_main(main_setup(Duration::from_secs(1), async |app| {
        app.start(actor, ()).await
    }));
    let app = runtime.block_on(app).er_test()?;
    let closed = app.close_now();
    runtime.block_on(running).er_test()?;

    drop(runtime);
    let report = aktor_block_on(closed).unwrap_err().1;
    assert!(report.contains("RuntimeDroppedActor"), "{report}");
    Ok(())
}

#[aktor]
async fn user_count(counter: &u32) -> u32 {
    *counter
}

#[aktor]
async fn add(counter: &mut Counter, by: u32) -> Result<u32, &'static str> {
    if by == 0 {
        return Err("give me something");
    }

    let value = counter.0.get() + by;

    counter.0.set(value);
    Ok(value)
}

#[tokio::test]
async fn late_calls() {
    // The app that was opened first in the process hears them, so no other test can have one.
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        let output = support::run_test("setup::late_calls", "own process");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        return;
    }

    let (tell, told) = std::sync::mpsc::channel();
    let other = aktor_main(AktorMainSetup {
        on_failure: Box::new(move |(failure, _)| tell.send(failure.what).unwrap()),
        ..super::main_setup(Duration::from_secs(5), async |_| {})
    });
    let other = other.await.unwrap();

    let actor = support::thread_actor(0u32, 1);
    let start = async |app: &AktorMainStarting| app.start(actor, ()).await;
    let app = aktor_main(super::main_setup(Duration::from_secs(5), start));
    let app = app.await.unwrap();
    app.close_now().await.unwrap();

    for _ in 0..2 {
        assert!(user_count(&app).into_future().now_or_never().is_none());
    }
    assert!(user_count(&app).into_future().now_or_never().is_none());

    other.close_now().await.unwrap();
    assert_eq!(
        told.iter().collect::<Vec<_>>(),
        [AktorWhat::CallAfterClose; 2]
    );
}

type Log = Arc<Mutex<Vec<(&'static str, u32)>>>;

#[tokio::test]
async fn counter() -> ErTest {
    let log = Log::default();
    let setup = {
        let log = log.clone();
        let before = log.clone();
        let after = log.clone();

        AktorNew {
            name: "BingoManden".into(),
            kind: AktorKind::TokioThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || Counter(Rc::new(Cell::new(0)))),
            end: async move |counter: Counter| {
                log.lock().unwrap().push(("end", counter.0.get()));
            },
        }
        .hooks(AktorHooks {
            before_each: Some(Box::new(move |counter: &mut Counter, _: AktorOperation| {
                before.lock().unwrap().push(("before", counter.0.get()));
            })),
            after_each: Some(Box::new(move |counter: &mut Counter, _: AktorOperation| {
                after.lock().unwrap().push(("after", counter.0.get()));
            })),
            ..AktorHooks::NONE
        })
    };

    let actors = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(setup, ()).await
    }))
    .await
    .er_test()?;

    add(&actors, 5).await.unwrap();
    add(&actors, 0).await.unwrap_err();

    let (input, mut output) = add::latest(&actors);
    input.send(3);
    output.next().await.unwrap().unwrap();

    actors.close_now().await.er_test()?;
    assert_eq!(
        *log.lock().unwrap(),
        [
            ("before", 0),
            ("after", 5),
            ("before", 5),
            ("after", 5),
            ("before", 5),
            ("after", 8),
            ("end", 8),
        ]
    );

    Ok(())
}
