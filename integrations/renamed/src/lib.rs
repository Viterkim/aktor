use actor::*;

#[derive(Default)]
pub struct State {
    pub value: usize,
}

#[aktor]
pub async fn add(state: &mut State, value: usize) -> usize {
    state.value += value;

    state.value
}

#[derive(Pak)]
pub struct Update {
    pub by: usize,
    #[pak(skip)]
    pub cached: String,
}

#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
mod storage {
    pub fn increment(state: &mut super::State, by: usize) {
        state.value += by;
    }
}

#[aktor(worker)]
pub fn update(state: &mut State, input: Update) -> Update {
    storage::increment(state, input.by);
    Update {
        by: state.value,
        cached: input.cached,
    }
}

impl AktorWebWorkerContract for State {
    type Config = ();
    type Start = AktorWebWorkerStart::Ready;
}

#[cfg(target_family = "wasm")]
#[aktor]
async fn local_count(value: &mut u32) -> u32 {
    *value += 1;
    *value
}

#[cfg(target_family = "wasm")]
pub async fn call_page(worker: &AktorWebWorker<State>, input: Update) {
    assert_eq!(local_count(&mut 0).await, 1);
    let (sender, _) = update(worker, input).latest();
    let sender: actor::AktorLatestOf<update> = sender;
    sender.send(Update {
        by: 1,
        cached: String::new(),
    });
    add(worker, 1).await;
}

#[cfg(target_family = "wasm")]
pub async fn update_runner(
    runner: &AktorRunner<AktorInRunner<AktorWebWorker<State>>>,
    input: Update,
) -> Result<Update, AktorRunnerEnded> {
    update(runner, input).await
}

#[cfg(not(target_family = "wasm"))]
pub async fn call_native(counter: &Aktor<State>, input: Update) {
    let (sender, _) = update(counter, input).latest();
    sender.send(Update {
        by: 1,
        cached: String::new(),
    });
    add(counter, 1).await;
}
