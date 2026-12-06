mod call;
mod opaque;
#[cfg(aktor_dedicated)]
mod request;

mod transport;

pub use call::{CallOutput, Direct, OwnedState, ReadCall, ReadState, WriteCall, WriteState};
pub use opaque::{ReadOpaque, WriteOpaque};
#[cfg(aktor_dedicated)]
pub use request::Queued;
pub use transport::{Borrowed, ReadDispatch, WriteDispatch};

use crate::operation::Operation;
#[cfg(aktor_dedicated)]
use crate::{
    listener::Handle,
    message::{Request, call_async},
};
use core::{future::Future, ops::AsyncFnOnce};

/// Dispatch through the local operation body.
#[doc(hidden)]
pub struct Native<Mode = ()>(core::marker::PhantomData<Mode>);

/// Dispatch through the transport implementation for the handle.
#[doc(hidden)]
pub struct Remote;

#[doc(hidden)]
pub struct DataCodec;

/// The codec of an `#[aktor(remote)]` function. A remote client only takes this one, so a plain
/// `#[aktor]` function on a client fails to compile instead of failing on the server.
#[doc(hidden)]
pub struct RemoteCodec<C>(core::marker::PhantomData<fn() -> C>);

/// A data transport used by generated operations with concrete signatures.
#[diagnostic::on_unimplemented(
    note = "Derive AktorData for the arguments and result of a worker call."
)]
pub trait Transport<S, I, O, Role = (), Codec = DataCodec, Mode = Remote> {
    type Request: core::future::IntoFuture;

    fn request(self, operation: Operation, input: I) -> Self::Request;
}

/// The local body and types needed when registering a concrete operation for transport.
#[doc(hidden)]
pub trait Export<Codec = DataCodec> {
    const REMOTE: bool = false;
    const NAME: &'static str = "";

    type State: 'static;
    type Input;
    type Output: 'static;
    type Role;

    #[cfg(not(all(
        target_family = "wasm",
        feature = "wasm_browser_workers",
        not(feature = "wasm_browser_worker_server")
    )))]
    /// The registry boxes the whole execution once, this future lives inside that box.
    fn run(
        self,
        state: &mut Self::State,
        input: Self::Input,
    ) -> impl Future<Output = Self::Output> + '_;
}
