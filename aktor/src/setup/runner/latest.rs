mod impls;
use super::{
    AktorRunner, AktorRunnerEnded, AktorRunnerHandle, AktorRunnerOwner, RunnerMember, Target,
};
#[cfg(not(target_family = "wasm"))]
use crate::queue::latest::{LatestResults, runner_results};
#[cfg(target_family = "wasm")]
use crate::worker::browser::{LatestResults, runner_results};
use crate::{
    AktorKillSwitch,
    latest::TypedSession,
    operation::Operation,
    start_context::{Application, GroupCreation},
    turn,
};
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use futures_util::Stream;

pin_project_lite::pin_project! {
    struct Results<T> {
        #[pin]
        stream: Option<T>,
        kill: AktorKillSwitch,
        closed: turn::DeadCall,
    }
}

trait RunnerStream: Stream {
    fn into_runner(
        self,
        kill: AktorKillSwitch,
    ) -> LatestResults<Result<Self::Item, AktorRunnerEnded>>;
}

#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    feature = "wasm_browser_workers"
))]
mod worker;
