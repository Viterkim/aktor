use super::*;
use core::panic::{RefUnwindSafe, UnwindSafe};

impl<'f, D: Described, F, Lease: 'f> Open<'f, Lease, Names<'_, (D, F)>> {
    #[inline(always)]
    pub fn new(_: F) -> Self {
        Self {
            types: PhantomData,
            lease: PhantomData,
        }
    }

    /// The closure never runs, it's only here for the type of its future.
    #[inline(always)]
    pub fn open<T, Fut>(
        self,
        target: T,
        operation: AktorOperation,
        _: impl FnOnce(Lease, D::Input) -> Fut,
    ) -> Opened<D, F, Lease, Fut, T>
    where
        F: Body<D::State, D::Input, D::Output> + Clone + Default,
        T: TypedSession<D::State, D::Input, D::Output, Lease, D::Role, D::Codec>,
    {
        let (sender, results) = target.session(operation, F::default());
        (AktorLatestOf::new(sender), results)
    }
}
// A `dyn` takes these two away, and somebody can have a call on the state in a `catch_unwind()`.
impl<'f, Lease: 'f, Types: ?Sized> UnwindSafe for Open<'f, Lease, Types> {}
impl<'f, Lease: 'f, Types: ?Sized> RefUnwindSafe for Open<'f, Lease, Types> {}
impl<'f, T, I, D, F, Lease: 'f, Fut, Stored> Factory<T, I, Fut>
    for Open<'f, Lease, Names<'_, (D, F)>>
where
    D: Described<Input = I>,
    F: Body<D::State, I, D::Output> + Clone + Default,
    T: TypedSession<D::State, I, D::Output, Lease, D::Role, D::Codec>,
    T::Sender<F, Fut>: InstallSender<I, Stored = Stored>,
    Stored: SendLatest<I>,
{
    type Sender = AktorLatestOf<D, Stored>;
    type Results = T::Results;

    #[inline(always)]
    fn create(self, target: T, operation: AktorOperation) -> (Self::Sender, Self::Results) {
        let (sender, results) = target.session::<F, Fut>(operation, F::default());
        (AktorLatestOf::new(sender.install()), results)
    }
}
