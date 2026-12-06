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

#[doc(hidden)]
pub struct Native<Mode = ()>(core::marker::PhantomData<Mode>);

#[doc(hidden)]
pub struct Remote;

#[doc(hidden)]
pub struct DataCodec;

// Remote clients only accept this codec, so a plain #[aktor] function fails to compile.
#[doc(hidden)]
pub struct RemoteCodec<C>(core::marker::PhantomData<fn() -> C>);

/// Data transport used by generated actor calls.
#[diagnostic::on_unimplemented(
    note = "Derive AktorData for the arguments and result of a worker call."
)]
pub trait Transport<S, I, O, Role = (), Codec = DataCodec, Mode = Remote> {
    type Request: core::future::IntoFuture;

    fn request(self, operation: Operation, input: I) -> Self::Request;
}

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
    fn run(
        self,
        state: &mut Self::State,
        input: Self::Input,
    ) -> impl Future<Output = Self::Output> + '_;
}
