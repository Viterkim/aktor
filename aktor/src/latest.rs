mod impls;
mod open;
#[cfg(any(aktor_threads, feature = "local"))]
pub(crate) mod slot;

#[doc(hidden)]
pub use open::Open;

use crate::{dispatch::Described, message::body::Body, operation::AktorOperation};
use core::{marker::PhantomData, ops::AsyncFnOnce};

/// The sender of a `latest()`, clone it to share. Store it as `AktorLatestOf<your_function>`.
///
/// Some kinds have a sender of their own when they're built next to threads. For `TokioLocal` and `BevyLocal` that's
/// `AktorLatestOf<find_users, AktorLocalLatestSender<(String,)>>` with your input in a tuple, and for a
/// `BrowserThread` next to Web Workers put an `AktorLatestSender` in there.
pub struct AktorLatestOf<D: Described, Inner = DefaultSender<<D as Described>::Input>> {
    pub inner: Inner,
    function: PhantomData<fn() -> D>,
}

#[cfg(aktor_calls_only)]
#[doc(hidden)]
#[derive(Debug)]
pub struct OpenPage<D>(pub PhantomData<fn() -> D>);

pub trait Factory<T, I, Fut> {
    type Sender: SendLatest<I>;
    type Results;

    fn create(self, target: T, operation: AktorOperation) -> (Self::Sender, Self::Results);
}

#[cfg(aktor_browser_workers)]
#[doc(hidden)]
pub type DefaultSender<I> = crate::worker::AktorWebWorkerLatestSender<I>;

#[cfg(all(not(aktor_browser_workers), any(aktor_threads, feature = "bevy")))]
#[doc(hidden)]
pub type DefaultSender<I> = crate::queue::latest::AktorLatestSender<I>;

#[cfg(all(
    not(aktor_browser_workers),
    not(any(aktor_threads, feature = "bevy")),
    feature = "local"
))]
#[doc(hidden)]
pub type DefaultSender<I> = crate::local::AktorLocalLatestSender<I>;

#[cfg(all(
    not(aktor_browser_workers),
    not(any(aktor_threads, feature = "bevy")),
    not(feature = "local")
))]
#[doc(hidden)]
pub type DefaultSender<I> = core::marker::PhantomData<I>;

pub trait SendLatest<I> {
    fn send(&self, input: I);
}

#[doc(hidden)]
pub trait InstallSender<I>: SendLatest<I> {
    type Stored: SendLatest<I>;
    fn install(self) -> Self::Stored;
}

pub trait Session<S, I, O, Role = (), Codec = crate::dispatch::DataCodec> {
    type Sender: SendLatest<I>;
    type Results;

    fn session<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        Self: Sized,
        S: 'static,
        I: 'static,
        O: 'static,
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
    {
        self.open(operation, function)
    }

    /// Looks like `session` twice, but Rust only finds out a closure's types from the bound on that one.
    #[doc(hidden)]
    fn open<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: Body<S, I, O> + Clone;
}

#[doc(hidden)]
pub trait TypedSession<S, I, O, Lease, Role = (), Codec = crate::dispatch::DataCodec> {
    type Sender<F, Fut>;
    type Results;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone;
}

#[doc(hidden)]
pub type Opened<D, F, Lease, Fut, T> = (
    AktorLatestOf<
        D,
        <T as TypedSession<
            <D as Described>::State,
            <D as Described>::Input,
            <D as Described>::Output,
            Lease,
            <D as Described>::Role,
            <D as Described>::Codec,
        >>::Sender<F, Fut>,
    >,
    <T as TypedSession<
        <D as Described>::State,
        <D as Described>::Input,
        <D as Described>::Output,
        Lease,
        <D as Described>::Role,
        <D as Described>::Codec,
    >>::Results,
);

pub trait WorkerSession<S, I, O, Role, Codec> {
    type Sender: SendLatest<I>;
    type Results;
    fn open_session(self, operation: AktorOperation) -> (Self::Sender, Self::Results);
}
