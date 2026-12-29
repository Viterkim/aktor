use super::*;
#[cfg(aktor_threads)]
use crate::queue::latest;

#[cfg(aktor_browser)]
impl<O> AktorBrowserLatestResults<O> {
    pub async fn next(&mut self) -> Option<O> {
        match &mut self.0 {
            #[cfg(aktor_browser_workers)]
            Source::Worker(results) => results.next().await,
            Source::Runner(stream) => {
                core::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await
            }
        }
    }
}
#[cfg(aktor_browser)]
impl<O> Stream for AktorBrowserLatestResults<O> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<O>> {
        match &mut self.get_mut().0 {
            #[cfg(aktor_browser_workers)]
            Source::Worker(results) => Pin::new(results).poll_next(cx),
            Source::Runner(stream) => stream.as_mut().poll_next(cx),
        }
    }
}
#[cfg(aktor_browser_workers)]
impl<O> From<WorkerResults<O>> for AktorBrowserLatestResults<O> {
    fn from(results: WorkerResults<O>) -> Self {
        Self(Source::Worker(results))
    }
}

#[cfg(aktor_threads)]
impl<O: 'static> RunnerStream for latest::AktorLatestResults<O> {
    type Results = latest::AktorLatestResults<Result<O, AktorRunnerEnded>>;

    fn into_runner(self) -> Self::Results {
        latest::runner_results(Box::pin(Results { stream: Some(self) }))
    }
}

#[cfg(aktor_browser)]
macro_rules! browser_results {
    ($results:ty) => {
        impl<O: 'static> RunnerStream for $results {
            type Results = AktorBrowserLatestResults<Result<O, AktorRunnerEnded>>;

            fn into_runner(self) -> Self::Results {
                AktorBrowserLatestResults(Source::Runner(Box::pin(Results { stream: Some(self) })))
            }
        }
    };
}
#[cfg(aktor_browser_workers)]
browser_results!(AktorBrowserLatestResults<O>);
#[cfg(aktor_browser_local)]
browser_results!(crate::AktorLocalLatestResults<O>);

impl<T: Stream> Stream for Results<T> {
    type Item = Result<T::Item, AktorRunnerEnded>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let Some(stream) = this.stream.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };

        let last = match core::task::ready!(turn::poll_answer(|| stream.poll_next(cx))) {
            Some(Some(value)) => return Poll::Ready(Some(Ok(value))),
            Some(None) => None,
            None => Some(Err(AktorRunnerEnded)),
        };

        this.stream.set(None);
        Poll::Ready(last)
    }
}

macro_rules! session {
    ($target:ty) => {
        impl<'a, S, I, O, Lease, Role, Codec, T, H> TypedSession<S, I, O, Lease, Role, Codec>
            for &'a $target
        where
            H: 'a,
            &'a H: TypedSession<S, I, O, Lease, Role, Codec, Results = T>,
            T: RunnerStream<Item = O>,
        {
            type Sender<F, Fut> =
                <&'a H as TypedSession<S, I, O, Lease, Role, Codec>>::Sender<F, Fut>;
            type Results = T::Results;

            #[inline(always)]
            fn session<F, Fut>(
                self,
                operation: AktorOperation,
                function: F,
            ) -> (Self::Sender<F, Fut>, Self::Results)
            where
                F: Body<S, I, O> + Clone,
            {
                let (sender, results) = TypedSession::session(self.target(), operation, function);
                (sender, results.into_runner())
            }
        }
    };
}
runner_targets!(session);
