#[cfg(feature = "testing")]
#[path = "../support/call.rs"]
mod closure;
#[cfg(feature = "local")]
use aktor::call::PushRequest;
use aktor::*;
#[cfg(feature = "testing")]
use closure::call;

#[path = "../support/mod.rs"]
pub mod support;

#[cfg(feature = "local")]
#[path = "../support/local_call.rs"]
mod local_closure;
#[cfg(feature = "local")]
use local_closure::local_call;

#[cfg(any(feature = "macros", feature = "testing"))]
#[path = "../support/soon.rs"]
mod soon;
#[cfg(any(feature = "macros", feature = "testing"))]
use soon::soon;

#[cfg(feature = "macros")]
use futures_util::FutureExt;
use std::time::Duration;
#[cfg(any(feature = "testing", all(feature = "macros", feature = "local")))]
use support::poll;

#[cfg(any(feature = "testing", feature = "local"))]
mod admission;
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

#[cfg(all(feature = "local", feature = "macros"))]
type Closed = fn(AktorClosed);

fn main_setup<F, S>(grace: Duration, start: F) -> AktorMainSetup<F, S>
where
    F: AsyncFnOnce(&AktorMainStarting) -> S,
{
    AktorMainSetup {
        start,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace,
        process: AktorProcess::KeepRunning,
    }
}

fn runner_setup<F, S>(grace: Duration, start: F) -> AktorRunnerSetup<F, S>
where
    F: AsyncFnOnce(&AktorRunnerStarting) -> S,
{
    AktorRunnerSetup {
        start,
        on_close: AktorOnClose::ToApp,
        grace: AktorGrace::Own(grace),
    }
}

fn empty_runner(app: &AktorMain, grace: Duration) -> AktorRunner {
    let setup = AktorEmptyRunnerSetup {
        on_close: AktorOnClose::ToApp,
        grace: AktorGrace::Own(grace),
    };
    aktor_empty_runner(app, setup)
}

fn thread(name: &str, at_stop: AktorAtStop) -> AktorThreadAsyncSetup {
    AktorThreadAsyncSetup {
        name: name.into(),
        kind: AktorThreadAsyncKind::Tokio,
        life: AktorLife::EndsOwner,
        at_stop,
    }
}

fn task(name: &str, at_stop: AktorAtStop) -> AktorTaskSetup {
    AktorTaskSetup {
        name: name.into(),
        kind: AktorTaskKind::Tokio(tokio::runtime::Handle::current()),
        life: AktorLife::EndsOwner,
        at_stop,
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
        failure_ids: core::num::NonZeroU128::MIN,
        on_failure: |(_, report)| std::eprintln!("{report}"),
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
