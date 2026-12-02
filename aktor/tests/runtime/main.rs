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
use std::time::Duration;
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

#[cfg(all(feature = "macros", feature = "local", feature = "embassy_cross_core"))]
mod teardown;

#[cfg(any(feature = "macros", feature = "testing"))]
async fn thread_actor<S: Send + 'static>(
    state: S,
    capacity: usize,
) -> (Aktor<S>, AktorStarted<Aktor<S>>) {
    let actors = aktor_start(AktorSetup {
        actors: support::thread_actor(state, capacity),
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.unwrap();

    {
        let actor = Aktor::clone(&actors);
        let owner = actors;
        (actor, owner)
    }
}

#[cfg(feature = "testing")]
async fn hold<S: 'static>(actor: &Aktor<S>) -> tokio::sync::oneshot::Sender<()> {
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    call(actor, async move |_| {
        entered.send(()).unwrap();
        gate.await.unwrap();
    })
    .cast()
    .await;
    running.await.unwrap();

    release
}

#[cfg(any(feature = "testing", all(feature = "local", feature = "macros")))]
async fn panics<F: std::future::Future>(future: F) -> bool {
    let mut future = Box::pin(future);

    std::future::poll_fn(|cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(std::task::Poll::Ready(_)) => std::task::Poll::Ready(false),
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Err(_) => std::task::Poll::Ready(true),
        }
    })
    .await
}
