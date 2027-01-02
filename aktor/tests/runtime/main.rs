#[cfg(all(feature = "macros", not(target_family = "wasm")))]
macro_rules! start_on {
    (app, $grace:expr, $($actor:ident),+) => {
        async {
            let app = support::test_app($grace);
            let actors = ($(aktor_start(&app, $actor).await.er_report()?),+);

            Ok::<_, String>((actors, app))
        }
        .await
    };
    (local, $grace:expr, $($actor:ident),+) => {
        aktor_local_app(local_setup(
            local::clock::Tokio,
            $grace,
            async |app| ($(app.start($actor, ()).await),+),
        ))
        .await
        .er_report()
        .map(|app| ((*app).clone(), app))
    };
}

#[cfg(any(feature = "testing", feature = "local"))]
mod admission;
#[cfg(feature = "testing")]
#[path = "../support/call.rs"]
mod closure;
#[cfg(feature = "macros")]
mod latest;
#[cfg(feature = "local")]
#[path = "../support/local_call.rs"]
mod local_closure;
mod loop_actor;
mod outcome;
#[cfg(any(feature = "testing", all(feature = "macros", feature = "local")))]
mod ownership;
#[cfg(feature = "testing")]
mod retirement;
#[cfg(all(feature = "macros", not(target_family = "wasm")))]
mod setup;
#[cfg(feature = "macros")]
mod spawned;
#[path = "../support/mod.rs"]
pub mod support;
#[cfg(feature = "macros")]
mod task;
#[cfg(all(feature = "macros", feature = "embassy_cross_core"))]
mod teardown;

#[cfg(feature = "local")]
use aktor::call::PushRequest;
use aktor::*;
#[cfg(feature = "testing")]
use closure::call;
#[cfg(feature = "macros")]
use futures_util::FutureExt;
#[cfg(feature = "local")]
use local_closure::local_call;
use std::time::Duration;
#[cfg(any(feature = "testing", all(feature = "macros", feature = "local")))]
use support::poll;
#[cfg(any(feature = "macros", feature = "testing"))]
use support::soon;
use tokio::runtime::Handle;

#[cfg(all(feature = "local", feature = "macros"))]
type Closed = fn(AktorClosed);

#[cfg(feature = "macros")]
fn app_setup(grace: Duration) -> AktorAppSetup {
    AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
    }
}

fn task_setup<Kind>(name: &str, kind: Kind, at_stop: AktorAtStop) -> AktorTaskSetup<Kind> {
    AktorTaskSetup {
        if_it_ends: AktorIfItEnds::OwnerCloses,
        ..support::task_setup(name, kind, at_stop)
    }
}

#[cfg(all(feature = "local", feature = "macros"))]
type Spawner = fn(message::LocalFuture<'static, ()>);

#[cfg(all(feature = "local", feature = "macros"))]
fn local_setup<C, F, S>(
    clock: C,
    grace: Duration,
    start: F,
) -> AktorLocalAppSetup<C, Spawner, F, Closed, (), S>
where
    C: local::clock::AktorGroupClock,
    F: AsyncFnOnce(&local::AktorStarting<C>) -> S,
{
    AktorLocalAppSetup {
        failure_ids: core::num::NonZeroU128::MIN,
        on_failure: |(_, report)| std::eprintln!("{report}"),
        clock,
        spawn: |future| {
            tokio::task::spawn_local(future);
        },
        start,
        on_close: |_| {},
        grace: AktorLimit::For(grace),
    }
}

#[cfg(any(feature = "macros", feature = "testing"))]
async fn thread_actor<S: Send + 'static>(state: S, capacity: usize) -> (Aktor<S>, AktorApp) {
    support::start(support::thread_definition(state, capacity))
        .await
        .unwrap()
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
