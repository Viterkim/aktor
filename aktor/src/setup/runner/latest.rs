mod impls;
#[cfg(aktor_browser_workers)]
mod worker;

use super::{AktorInRunner, AktorRunner, AktorRunnerEnded, Target};
#[cfg(aktor_browser_workers)]
use crate::worker::browser::WorkerResults;
use crate::{latest::TypedSession, message::body::Body, operation::AktorOperation, turn};
use core::{
    pin::Pin,
    task::{Context, Poll},
};
use futures_util::Stream;

#[cfg(aktor_browser)]
pub struct AktorBrowserLatestResults<O>(Source<O>);

#[cfg(aktor_browser)]
enum Source<O> {
    #[cfg(aktor_browser_workers)]
    Worker(WorkerResults<O>),
    Runner(Pin<Box<dyn Stream<Item = O>>>),
}

pin_project_lite::pin_project! {
    struct Results<T> {
        #[pin]
        stream: Option<T>,
    }
}

pub trait RunnerStream: Stream {
    type Results;

    fn into_runner(self) -> Self::Results;
}

#[cfg(aktor_browser)]
shows! {
    [O] AktorBrowserLatestResults<O>;
}
