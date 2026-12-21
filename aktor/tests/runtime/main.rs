#[cfg(feature = "testing")]
#[path = "../support/call.rs"]
mod closure;
use aktor::*;
#[cfg(feature = "testing")]
use closure::call;

#[path = "../support/mod.rs"]
pub mod support;

#[cfg(any(feature = "macros", feature = "testing"))]
use futures_util::FutureExt;
use std::{convert::Infallible, time::Duration};
#[cfg(any(feature = "testing", feature = "macros", feature = "local"))]
use support::poll;

#[cfg(any(feature = "testing", feature = "local"))]
mod admission;
mod deadlines;
#[cfg(feature = "macros")]
mod latest;
mod loop_actor;
mod outcome;
#[cfg(any(feature = "testing", all(feature = "macros", feature = "local")))]
mod ownership;
mod retirement;
#[cfg(all(feature = "macros", not(target_family = "wasm")))]
mod setup;
#[cfg(feature = "macros")]
mod spawned;

#[cfg(feature = "macros")]
mod task;

#[cfg(all(feature = "macros", feature = "embassy_cross_core"))]
mod teardown;

type Closed = fn(AktorShutdownReport);

/// What a `start` returns when nothing it starts has an error of its own.
type Boot<T> = Result<T, (Infallible, String)>;

fn main_setup<F, S>(grace: Duration, start: F) -> AktorMainSetup<F, Closed, S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_close: |_| {},
        grace: AktorGrace {
            duration: grace,
            process: AktorProcess::KeepRunning,
        },
    }
}

fn runner_setup<F, S>(grace: Duration, start: F) -> AktorRunnerSetup<F, Closed, S>
where
    F: AsyncFnOnce(&AktorRunnerStarting) -> S,
{
    AktorRunnerSetup {
        start,
        on_close: |_| {},
        grace,
    }
}

#[cfg(all(feature = "local", feature = "macros"))]
type Spawner = fn(message::LocalFuture<'static, ()>);

#[cfg(all(feature = "local", feature = "macros"))]
fn local_setup<C, F, S>(
    clock: C,
    grace: Duration,
    start: F,
) -> AktorLocalMainSetup<C, Spawner, F, Closed, (), S>
where
    C: local::clock::AktorGroupClock,
    F: AsyncFnOnce(&local::AktorMainStarting<C>) -> S,
{
    AktorLocalMainSetup {
        clock,
        spawn: |future| {
            tokio::task::spawn_local(future);
        },
        start,
        on_close: |_| {},
        grace,
    }
}

#[cfg(any(feature = "macros", feature = "testing"))]
async fn thread_actor<S: Send + 'static>(
    state: S,
    capacity: usize,
) -> (Aktor<S>, AktorMain<Aktor<S>>) {
    let actor = support::thread_actor(state, capacity);
    let app = aktor_main(main_setup(Duration::from_secs(5), async |app| {
        app.start(actor, ()).await
    }))
    .await
    .unwrap();

    (Aktor::clone(&app), app)
}

#[cfg(feature = "testing")]
async fn hold<S: 'static>(actor: &Aktor<S>) -> tokio::sync::oneshot::Sender<()> {
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    drop(
        call(actor, async move |_| {
            entered.send(()).unwrap();
            gate.await.unwrap();
        })
        .push(),
    );
    running.await.unwrap();

    release
}
