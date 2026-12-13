use super::*;

#[cfg(aktor_browser)]
impl<O> AktorLatestResults<O> {
    pub async fn next(&mut self) -> Option<O> {
        match &mut self.0 {
            #[cfg(feature = "wasm_browser_workers")]
            Source::Worker(results) => results.next().await,
            Source::Runner(stream) => {
                core::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await
            }
        }
    }
}
#[cfg(aktor_browser)]
impl<O> Stream for AktorLatestResults<O> {
    type Item = O;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<O>> {
        match &mut self.get_mut().0 {
            #[cfg(feature = "wasm_browser_workers")]
            Source::Worker(results) => Pin::new(results).poll_next(cx),
            Source::Runner(stream) => stream.as_mut().poll_next(cx),
        }
    }
}
#[cfg(all(aktor_browser, feature = "wasm_browser_workers"))]
impl<O> From<WorkerResults<O>> for AktorLatestResults<O> {
    fn from(results: WorkerResults<O>) -> Self {
        Self(Source::Worker(results))
    }
}

#[cfg(aktor_dedicated)]
impl<T: Stream + Send + 'static> RunnerStream for T {
    fn into_runner(self) -> AktorLatestResults<Result<Self::Item, AktorRunnerEnded>> {
        runner_results(Box::pin(Results { stream: Some(self) }))
    }
}
#[cfg(aktor_browser)]
impl<T: Stream + 'static> RunnerStream for T {
    fn into_runner(self) -> AktorLatestResults<Result<Self::Item, AktorRunnerEnded>> {
        AktorLatestResults(Source::Runner(Box::pin(Results { stream: Some(self) })))
    }
}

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
    ($target:ty, $($generics:tt)*) => {
        impl<'a, S, I, O, Lease, Role, Codec, T, $($generics)*> TypedSession<S, I, O, Lease, Role, Codec>
            for &'a $target
        where
            H: 'a,
            &'a H: TypedSession<S, I, O, Lease, Role, Codec, Results = T>,
            T: RunnerStream<Item = O>,
        {
            type Sender<Fut> = <&'a H as TypedSession<S, I, O, Lease, Role, Codec>>::Sender<Fut>;
            type Results = AktorLatestResults<Result<O, AktorRunnerEnded>>;

            fn session<F, Fut>(
                self,
                operation: AktorOperation,
                function: F,
                factory: fn(Lease, I) -> Fut,
            ) -> (Self::Sender<Fut>, Self::Results)
            where
                F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
                Fut: Future<Output = (Lease, O)>,
            {
                let (sender, results) = TypedSession::session(self.target(), operation, function, factory);
                (sender, results.into_runner())
            }
        }
    };
}
runner_targets!(session);
