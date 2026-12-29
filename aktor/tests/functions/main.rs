#[path = "../support/mod.rs"]
pub mod support;

mod calls;
mod composition;
#[cfg(aktor_remote_server)]
mod data;
#[cfg(feature = "local")]
mod local;
mod location;
#[cfg(feature = "local")]
mod outputs;
#[cfg(feature = "testing")]
mod presets;
mod signatures;

use aktor::*;
use std::time::Duration;
use support::main_setup;

fn start<Start, S, Form>(start: Start) -> (S::Value, AktorMain<S::Value>)
where
    Start: AsyncFnOnce(&AktorMainStarting) -> S,
    S: AktorOutput<Form, Value: Clone>,
{
    let started = aktor_main(main_setup(Duration::from_secs(5), start));
    let app = aktor_block_on(started).unwrap();
    (S::Value::clone(&app), app)
}

fn thread_actor<S: Send + 'static>(state: S) -> (Aktor<S>, AktorMain<Aktor<S>>) {
    let actor = AktorNew {
        name: "test".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || state),
        end: (),
    };

    start(async |app| app.start(actor, ()).await)
}

#[tokio::test]
async fn startup_context() {
    let actor = AktorNew {
        name: "broken database".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(async || Err::<(), _>(((), String::from("failed to open")))),
        end: (),
    };
    let start = aktor_main(main_setup(Duration::from_secs(1), async |app| {
        app.start(actor, ()).await
    }));

    let (_, report) = start.await.err().unwrap();
    assert!(
        report.contains("broken database") && report.contains("TokioThread"),
        "{report}"
    );
}

#[tokio::test]
async fn macro_block_and_fn_ptr_lifetime() {
    macro_rules! define_op {
        ($name:ident, $value:ident, $body:block) => {
            #[aktor]
            async fn $name($value: &mut u32) -> u32 $body
        };
    }
    define_op!(bump, value, {
        *value += 1;
        *value
    });

    #[aktor]
    async fn inspect(_: &mut (), text: &'static str, callback: fn(&str) -> usize) -> usize {
        callback(text)
    }

    let mut count = 4;
    assert_eq!(bump(&mut count).await, 5);
    assert_eq!(inspect(&mut (), "aktor", str::len).await, 5);
}
