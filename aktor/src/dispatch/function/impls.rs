use super::*;
#[cfg(aktor_calls_only)]
use crate::latest::{AktorLatestOf, WorkerSession};
use crate::{
    call::{Built, Parts},
    latest::TypedSession,
};
use core::panic::Location;

impl Access for Read {}
impl Access for Write {}
impl<A: Access> Access for Generic<A> {}

impl<I, O> Signature for Many<I, O> {
    type Input = I;
    type Output = O;
}

impl<E, A, S, F: Signature, R, C> Described for Function<E, A, S, F, R, C> {
    type Export = E;
    type State = S;
    type Input = F::Input;
    type Output = F::Output;
    type Role = R;
    type Codec = C;
    type On<Actual> = Function<E, A, S, F, Actual, C>;
}

impl<E: ReadExport> Export for E {
    type Function = E::Function;

    const REMOTE: bool = E::REMOTE;
    const NAME: &'static str = E::NAME;
    const ARGUMENTS: &'static [&'static str] = E::ARGUMENTS;

    #[inline]
    fn run(
        state: &mut State<E::Function>,
        input: Input<E::Function>,
    ) -> impl Future<Output = Output<E::Function>> {
        <E as ReadExport>::run(state, input)
    }
}

#[cfg(aktor_calls_only)]
impl<E: Export> Exported for E {
    type Function = E::Function;

    const REMOTE: bool = E::REMOTE;
    const NAME: &'static str = E::NAME;
    const ARGUMENTS: &'static [&'static str] = E::ARGUMENTS;
}

impl<E, A, S, F, R, C> Function<E, A, S, F, R, C>
where
    Self: Described<Export = E>,
    E: Exported,
{
    #[doc(hidden)]
    pub const NAME: &'static str = E::NAME;
}

impl<E, A: Access, S, F: Signature, R, C> Function<E, A, S, F, R, C>
where
    Self: 'static,
    E: Export<Function = Self>,
{
    /// Open a session without sending an input. You only get results for the latest input.
    #[track_caller]
    pub fn latest<'f, T, Mode, Actual>(
        app: T,
    ) -> WriteSession<T, Mode, Self, Actual, impl Future<Output = (T::Lease, F::Output)> + 'f>
    where
        T: WriteState<S, Actual, Mode> + SameRole<Native<Mode>, With<R>, Actual>,
        T::Lease: 'f,
        T: TypedSession<
                S,
                F::Input,
                F::Output,
                <T as WriteState<S, Actual, Mode>>::Lease,
                Actual,
                C,
            >,
    {
        let session = Open::new(Runs::<E>(PhantomData));
        session.open(app, operation::<Self>(), <E as Export>::open::<T::Lease>)
    }
}

#[cfg(aktor_calls_only)]
impl<E: Exported, S, F: Signature, R, C> Function<E, Page, S, F, R, C> {
    /// Open a session without sending an input. You only get results for the latest input.
    #[track_caller]
    pub fn latest<T, Actual>(app: T) -> PageSession<Self, Actual, T::Sender, T::Results>
    where
        T: WorkerSession<S, F::Input, F::Output, Actual, C> + SameRole<Remote, With<R>, Actual>,
    {
        let (sender, results) = app.open_session(operation::<Self>());

        (AktorLatestOf::new(sender), results)
    }
}

pub type State<D> = <D as Described>::State;
pub type Input<D> = <D as Described>::Input;
pub type Output<D> = <D as Described>::Output;

// With `inline(always)` these end up next to the function you wrote. Without it every edit to one body
// makes rustc build them again for all functions.
#[track_caller]
#[inline(always)]
pub fn operation<D: Described<Export: Exported>>() -> AktorOperation {
    AktorOperation {
        name: <D::Export as Exported>::NAME,
        caller: Location::caller(),
    }
}

macro_rules! call {
    ($name:ident, $request:ident, $returns:ident, $dispatch:ident, $export:ident, $runs:ident) => {
        #[track_caller]
        #[inline(always)]
        pub fn $name<'f, T, Mode, D>(
            app: T,
            input: D::Input,
        ) -> $returns<'f, T, Mode, D, impl Future<Output = (T::Lease, D::Output)> + 'f>
        where
            D: Described<
                    Export: $export<
                        Function: Described<State = State<D>, Input = Input<D>, Output = Output<D>>,
                    >,
                > + 'static,
            T: $dispatch<Mode, D>,
        {
            let parts = Parts {
                target: app,
                input,
                operation: operation::<D>(),
            };

            AktorCall::new(
                Built::new(parts, $request::<T, Mode, D>),
                Open::new($runs::<D::Export>(PhantomData)),
            )
        }

        #[inline(always)]
        fn $request<'f, T, Mode, D>(
            app: T,
            input: D::Input,
            operation: AktorOperation,
        ) -> T::Request<$runs<D::Export>, impl Future<Output = (T::Lease, D::Output)> + 'f>
        where
            D: Described<
                    Export: $export<
                        Function: Described<State = State<D>, Input = Input<D>, Output = Output<D>>,
                    >,
                > + 'static,
            T: $dispatch<Mode, D>,
            T::Lease: 'f,
        {
            app.request(
                input,
                operation,
                $runs::<D::Export>(PhantomData),
                <D::Export as $export>::open::<T::Lease>,
            )
        }
    };
}
call!(read, read_request, Reading, ReadDispatch, ReadExport, Reads);
call!(write, write_request, Writing, WriteDispatch, Export, Runs);

#[cfg(aktor_calls_only)]
#[track_caller]
pub fn page<T, Mode, D>(app: T, input: D::Input) -> Paging<T, Mode, D>
where
    D: Described<Export: Exported>,
    T: Transport<D::State, D::Input, D::Output, D::Role, D::Codec, Mode>,
{
    let parts = Parts {
        target: app,
        input,
        operation: operation::<D>(),
    };

    AktorCall::new(
        Built::new(parts, |app, input, operation| app.request(operation, input)),
        crate::latest::OpenPage(PhantomData),
    )
}
