use super::*;

impl<D: Described, X> AktorLatestOf<D, X> {
    pub fn new(inner: X) -> Self {
        Self {
            inner,
            function: PhantomData,
        }
    }

    /// For storing a sender from `your_function::latest(&task)` as `AktorLatestOf<your_function>`.
    pub fn stored(self) -> AktorLatestOf<D, X::Stored>
    where
        X: InstallSender<D::Input>,
    {
        AktorLatestOf::new(self.inner.install())
    }
}
impl<D: Described, X: Clone> Clone for AktorLatestOf<D, X> {
    fn clone(&self) -> Self {
        Self::new(self.inner.clone())
    }
}
impl<D: Described<Input = I>, I, X: SendLatest<I>> SendLatest<I> for AktorLatestOf<D, X> {
    fn send(&self, input: I) {
        self.inner.send(input);
    }
}
#[cfg(aktor_remote)]
impl<D: Described, X: crate::call::RetryRequest> crate::call::RetryRequest for AktorLatestOf<D, X> {
    type Options = X::Options;

    fn attempts(self, options: Self::Options) -> Self {
        Self::new(self.inner.attempts(options))
    }
}

#[cfg(aktor_calls_only)]
impl<T, I, Fut, D> Factory<T, I, Fut> for OpenPage<D>
where
    D: Described<Input = I>,
    T: WorkerSession<D::State, I, D::Output, D::Role, D::Codec>,
{
    type Sender = AktorLatestOf<D, T::Sender>;
    type Results = T::Results;

    fn create(self, target: T, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        let (sender, results) = target.open_session(operation);

        (AktorLatestOf::new(sender), results)
    }
}

shows! {
    [D: Described, Inner] AktorLatestOf<D, Inner>;
}
