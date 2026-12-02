use crate::operation::Operation;
use core::ops::AsyncFnOnce;

/// Only marked functions get one, so a missing impl means a missing `#[aktor(latest)]`.
#[diagnostic::on_unimplemented(
    message = "`latest` needs `#[aktor(latest)]` on this function",
    label = "this function wasn't marked `latest`",
    note = "in a generic helper that forwards a `Call`, add `L: aktor::latest::Factory<T, I>` to the helper instead"
)]
pub trait Factory<T, I> {
    type Sender: SendLatest<I>;
    type Results;

    fn create(self, target: T, operation: Operation) -> (Self::Sender, Self::Results);
}

/// The factory of a function without `latest`. It never implements `Factory`, so `.latest()` on
/// it fails with `Factory`'s message.
#[doc(hidden)]
pub struct AddAktorLatest;

/// Never implemented. Stands in for `latest` on a function that wasn't marked, so calling it says
/// what's missing.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`latest` needs `#[aktor(latest)]` on this function",
    label = "this function wasn't marked `latest`"
)]
pub trait Marked {}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
#[doc(hidden)]
pub type DefaultSender<I> = crate::worker::LatestSender<I>;

#[cfg(all(
    not(all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )),
    any(aktor_dedicated, feature = "bevy")
))]
#[doc(hidden)]
pub type DefaultSender<I> = crate::queue::latest::LatestSender<I>;

#[cfg(all(
    not(all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )),
    not(any(aktor_dedicated, feature = "bevy")),
    feature = "local"
))]
#[doc(hidden)]
pub type DefaultSender<I> = crate::local::LatestSender<I>;

#[cfg(all(
    not(all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )),
    not(any(aktor_dedicated, feature = "bevy")),
    not(feature = "local")
))]
#[doc(hidden)]
pub type DefaultSender<I> = core::marker::PhantomData<I>;

/// Update one ongoing operation.
pub trait SendLatest<I> {
    fn send(&self, input: I);
}

#[doc(hidden)]
pub trait InstallSender<I>: SendLatest<I> {
    type Stored: SendLatest<I>;
    fn install(self) -> Self::Stored;
}

#[cfg(any(aktor_dedicated, feature = "local"))]
macro_rules! installed_sender {
    ($sender:ty) => {
        impl<I> InstallSender<I> for $sender {
            type Stored = Self;

            fn install(self) -> Self {
                self
            }
        }
    };
}

#[cfg(any(aktor_dedicated, feature = "bevy"))]
installed_sender!(crate::queue::latest::LatestSender<I>);
#[cfg(feature = "local")]
installed_sender!(crate::local::LatestSender<I>);
#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
installed_sender!(crate::cross_core::LatestSender<I>);
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
installed_sender!(crate::worker::LatestSender<I>);

/// Open a session with a custom operation on actor state.
pub trait Session<S, I, O, Role = (), Codec = crate::dispatch::DataCodec> {
    type Sender: SendLatest<I>;
    type Results;

    fn session<F>(self, operation: Operation, function: F) -> (Self::Sender, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static;
}

#[doc(hidden)]
pub trait TypedSession<S, I, O, Lease, Role = (), Codec = crate::dispatch::DataCodec> {
    type Sender<Fut>;
    type Results;

    fn session<F, Fut>(
        self,
        operation: Operation,
        function: F,
        factory: fn(Lease, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: core::future::Future<Output = (Lease, O)>;
}

/// A worker opens a session by operation name. The page has no local function to pass.
pub trait WorkerSession<S, I, O, Role, Codec> {
    type Sender: SendLatest<I>;
    type Results;
    fn open_session(self, operation: Operation) -> (Self::Sender, Self::Results);
}
