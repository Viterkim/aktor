use super::*;

impl<T> Results<T> {
    fn new(stream: T, kill: AktorKillSwitch) -> Self {
        Self {
            stream: Some(stream),
            kill,
            closed: Default::default(),
        }
    }
}

#[cfg(not(target_family = "wasm"))]
impl<T: Stream + Send + 'static> RunnerStream for T {
    fn into_runner(
        self,
        kill: AktorKillSwitch,
    ) -> LatestResults<Result<Self::Item, AktorRunnerEnded>> {
        runner_results(Box::pin(Results::new(self, kill)))
    }
}
#[cfg(target_family = "wasm")]
impl<T: Stream + 'static> RunnerStream for T {
    fn into_runner(
        self,
        kill: AktorKillSwitch,
    ) -> LatestResults<Result<Self::Item, AktorRunnerEnded>> {
        runner_results(Box::pin(Results::new(self, kill)))
    }
}

impl<T: Stream> Stream for Results<T> {
    type Item = Result<T::Item, AktorRunnerEnded>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        let Some(stream) = this.stream.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };

        let poll = turn::poll_answer(|| stream.poll_next(cx));
        match poll {
            Poll::Ready(Some(Some(value))) => return Poll::Ready(Some(Ok(value))),
            Poll::Ready(Some(None)) => {
                this.stream.set(None);
                return Poll::Ready(None);
            }
            Poll::Ready(None) => {}
            Poll::Pending if !this.closed.runner_closed(cx, this.kill) => return Poll::Pending,
            Poll::Pending => {}
        }

        this.stream.set(None);
        Poll::Ready(Some(Err(AktorRunnerEnded)))
    }
}

macro_rules! session {
    ($target:ty, $($generics:tt)*) => {
        impl<'a, S, I, O, Lease, Role, Codec, T, $($generics)*> TypedSession<S, I, O, Lease, Role, Codec>
            for &'a $target
        where
            H: Application,
            &'a H: TypedSession<S, I, O, Lease, Role, Codec, Results = T>,
            T: RunnerStream<Item = O>,
        {
            type Sender<Fut> = <&'a H as TypedSession<S, I, O, Lease, Role, Codec>>::Sender<Fut>;
            type Results = LatestResults<Result<O, AktorRunnerEnded>>;

            fn session<F, Fut>(
                self,
                operation: Operation,
                function: F,
                factory: fn(Lease, I) -> Fut,
            ) -> (Self::Sender<Fut>, Self::Results)
            where
                F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
                Fut: Future<Output = (Lease, O)>,
            {
                let (sender, results) = TypedSession::session(self.target(), operation, function, factory);
                let kill = self.target().application(GroupCreation);
                (sender, results.into_runner(kill))
            }
        }
    };
}
runner_targets!(session);
