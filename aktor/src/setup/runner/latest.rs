mod impls;
#[cfg(all(aktor_browser, feature = "wasm_browser_workers"))]
mod worker;

use super::{
    AktorRunner, AktorRunnerEnded, AktorRunnerHandle, AktorRunnerOwner, RunnerMember, Target,
};
#[cfg(aktor_dedicated)]
use crate::queue::latest::{AktorLatestResults, runner_results};
#[cfg(all(aktor_browser, feature = "wasm_browser_workers"))]
use crate::worker::browser::WorkerResults;
use crate::{latest::TypedSession, operation::AktorOperation, turn};
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use futures_util::Stream;

#[cfg(aktor_browser)]
pub struct AktorLatestResults<O>(Source<O>);

#[cfg(aktor_browser)]
enum Source<O> {
    #[cfg(feature = "wasm_browser_workers")]
    Worker(WorkerResults<O>),
    Runner(Pin<Box<dyn Stream<Item = O>>>),
}

pin_project_lite::pin_project! {
    struct Results<T> {
        #[pin]
        stream: Option<T>,
    }
}

trait RunnerStream: Stream {
    fn into_runner(self) -> AktorLatestResults<Result<Self::Item, AktorRunnerEnded>>;
}
