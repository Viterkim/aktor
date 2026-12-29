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
#[cfg(any(feature = "macros", feature = "testing", feature = "local"))]
use support::main_setup;
#[cfg(any(feature = "testing", all(feature = "macros", feature = "local")))]
use support::poll;
#[cfg(any(feature = "macros", feature = "testing"))]
use support::soon;
use support::{runner_setup, thread_setup};

#[cfg(all(feature = "local", feature = "macros"))]
type Closed = fn(AktorClosed);

fn task_setup(name: &str, at_stop: AktorAtStop) -> AktorTaskSetup {
    AktorTaskSetup {
        name: name.into(),
        kind: AktorTaskKind::Tokio(tokio::runtime::Handle::current()),
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerCloses,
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
        grace: AktorLimit::For(grace),
    }
}

#[cfg(any(feature = "macros", feature = "testing"))]
async fn thread_actor<S: Send + 'static>(
    state: S,
    capacity: usize,
) -> (Aktor<S>, AktorMain<Aktor<S>>) {
    let app = support::start(support::thread_definition(state, capacity))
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
