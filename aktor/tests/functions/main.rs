#![cfg(feature = "macros")]

use aktor::message::Reply;
use aktor::*;

mod calls;
mod composition;
#[cfg(any(feature = "wasm_browser_workers", all(feature = "remote", unix)))]
mod data;
#[cfg(feature = "local")]
mod local;
mod location;
mod outputs;
#[cfg(feature = "testing")]
mod presets;
mod signatures;

/// The handles and the group that owns the actors, keep the group around while calling.
fn start<Path, Actors: AktorActors<Path, Group = AktorGroup>>(
    actors: Actors,
) -> (Actors::Handles, AktorStarted<Actors::Handles>)
where
    Actors::Handles: Clone,
{
    let started = aktor_start(AktorSetup {
        actors,
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: std::time::Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });

    {
        let (app, _) = aktor::executor::block_on(started).unwrap();
        let actors = Actors::Handles::clone(&app);
        (actors, app)
    }
}

/// An actor holding `state` on its own thread, for calling through a handle.
fn thread_actor<S: Send + 'static>(state: S) -> (Aktor<S>, AktorStarted<Aktor<S>>) {
    start(AktorNew {
        name: "test".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async move || state),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    })
}

#[tokio::test]
async fn startup_context() {
    for capacity in [0, 1] {
        let start = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "broken database".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Try(async || Err::<(), _>(((), String::from("failed to open")))),
                end: (),
                capacity,
                hooks: AktorHooks::NONE,
            },
            grace: AktorGrace {
                duration: core::time::Duration::from_secs(1),
                stuck: AktorGroupStuck::KeepRunning,
            },
            on_close: |_| {},
        });

        let (_, report) = start.await.err().unwrap();
        assert!(
            report.contains("broken database") && report.contains("TokioThread"),
            "{report}"
        );
    }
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
    async fn inspect<'a>(_: &mut (), text: &'a str, callback: fn(&'a str) -> usize) -> usize {
        callback(text)
    }

    let mut count = 4;
    assert_eq!(bump(&mut count).await, 5);
    assert_eq!(inspect(&mut (), "aktor", str::len).await, 5);
}
