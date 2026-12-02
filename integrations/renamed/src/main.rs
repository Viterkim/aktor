use actor::*;
#[cfg(not(target_family = "wasm"))]
use er::*;
#[cfg(not(target_family = "wasm"))]
use std::time::Duration;

#[derive(Default)]
pub struct State {
    pub value: usize,
}

#[aktor]
pub async fn add(state: &mut State, value: usize) -> usize {
    state.value += value;

    state.value
}

#[derive(AktorData, Debug, Clone, PartialEq)]
pub struct Update {
    pub by: usize,
    #[aktor(skip)]
    pub cached: String,
}

#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
mod storage {
    pub fn increment(state: &mut super::State, by: usize) {
        state.value += by;
    }
}

#[aktor(worker, latest)]
pub async fn update(state: &mut State, input: Update) -> Update {
    storage::increment(state, input.by);
    Update {
        by: state.value,
        cached: input.cached,
    }
}

impl AktorWorkerContract for State {
    type State = Self;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = ();
    type EndError = ();
}

#[cfg(target_family = "wasm")]
#[aktor]
async fn local_count(value: &mut u32) -> u32 {
    *value += 1;
    *value
}

#[cfg(target_family = "wasm")]
pub async fn call_page(worker: &worker::Worker<State>, input: Update) {
    assert_eq!(local_count(&mut 0).await, 1);
    let (sender, _) = update(worker, input).latest();
    let sender: update::Sender = sender;
    sender.send(Update {
        by: 1,
        cached: String::new(),
    });
    add(worker, 1).await;
}

#[cfg(target_family = "wasm")]
pub async fn update_runner(
    runner: &AktorRunner<worker::Worker<State>>,
    input: Update,
) -> Result<Update, AktorRunnerEnded> {
    update(runner, input).await
}

#[cfg(target_family = "wasm")]
fn main() {}

#[cfg(not(target_family = "wasm"))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let operations = actor::worker::Operations::for_actor::<State, ()>();

    assert_eq!(operations.0.len(), 2);
    assert!(
        operations
            .0
            .iter()
            .any(|name| name.contains("renamed::add"))
    );
    assert!(
        operations
            .0
            .iter()
            .any(|name| name.contains("[aktor-data]"))
    );

    let bytes = actor::data::encode(&Update {
        by: 7,
        cached: "local".into(),
    })
    .er(())?;
    assert_eq!(
        actor::data::decode::<Update>(&bytes).er(())?,
        Update {
            by: 7,
            cached: String::new()
        }
    );

    let actors = actor::aktor_start(AktorSetup {
        actors: AktorNew {
            name: "named counter".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: actor::AktorStart::Ready(async || State::default()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: actor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: actor::AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er(())?;

    assert_eq!(add(&actors, 85).await, 85);

    let input = Update {
        by: 1,
        cached: "kept locally".into(),
    };
    assert_eq!(
        update(&actors, input.clone()).await,
        Update {
            by: 86,
            cached: input.cached.clone()
        }
    );

    let (sender, mut results) = update(&actors, input).latest();
    assert_eq!(results.next().await.unwrap().by, 87);
    drop((sender, results));

    actors.close_now();
    assert!(!actors.wait_until_closed().await.failed());

    Ok(())
}
