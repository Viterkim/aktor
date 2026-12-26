pub mod variants {
    use core::marker::PhantomData;

    #[derive(Debug)]
    pub struct Ready;
    #[derive(Debug)]
    pub struct Try<E>(PhantomData<E>);
    #[derive(Debug)]
    pub struct Opened<R>(PhantomData<R>);
    #[derive(Debug)]
    pub struct TryOpened<R, E>(PhantomData<(R, E)>);
}

#[cfg(aktor_browser)]
use crate::setup::{
    AktorStartShape,
    runner::AktorInRunner,
    starting::{AktorMainGiven, AktorRunnerGiven, needs::AktorPlainHandle},
};
use pakke::Pak;

#[diagnostic::on_unimplemented(
    message = "expected an `AktorWebWorkerStart` variant",
    note = "use `Ready`, `Try<E>`, `Opened<R>` or `TryOpened<R, E>`"
)]
pub trait Start: 'static {
    type Ready: Pak + 'static;
    type Error: Pak + 'static;
    #[cfg(aktor_browser)]
    type Shape: AktorStartShape<Self::Error>;
    #[cfg(aktor_browser)]
    type Given<W: StartedWorker>: AktorMainGiven + AktorRunnerGiven + 'static;

    const KIND: &'static str;

    #[cfg(aktor_browser)]
    fn give<W: StartedWorker>(worker: W, ready: Self::Ready) -> Self::Given<W>;
}

#[cfg(aktor_browser)]
pub trait StartedWorker:
    AktorPlainHandle + AktorMainGiven + AktorRunnerGiven<Safe = AktorInRunner<Self>> + 'static
{
}
#[cfg(aktor_browser)]
impl<W> StartedWorker for W where
    W: AktorPlainHandle + AktorMainGiven + AktorRunnerGiven<Safe = AktorInRunner<W>> + 'static
{
}
