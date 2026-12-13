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

use crate::operation::AktorOperation;
#[cfg(aktor_dedicated)]
use crate::{
    listener::Handle,
    message::{AktorRequest, call_async},
};
use core::{future::Future, ops::AsyncFnOnce};

#[doc(hidden)]
pub struct Native<Mode = ()>(core::marker::PhantomData<Mode>);

#[doc(hidden)]
pub struct Remote;

#[doc(hidden)]
pub struct DataCodec;

#[doc(hidden)]
pub struct RemoteCodec<C>(core::marker::PhantomData<fn() -> C>);

#[diagnostic::on_unimplemented(
    note = "Check the actor's state type and role. Derive AktorData for the arguments and result of a worker call."
)]
pub trait Transport<S, I, O, Role = (), Codec = DataCodec, Mode = Remote> {
    type Request: core::future::IntoFuture;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request;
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
