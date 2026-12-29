mod call;
mod function;
mod role;
mod transport;

pub use call::{Direct, OnHandle, OwnedState, ReadCall, ReadState, WriteCall, WriteState};
pub use function::Function;
#[doc(hidden)]
pub use function::{
    Access, Described, Export, Exported, Generic, GenericReadFn, GenericWriteFn, Input, Many, On,
    Output, Read, ReadExport, ReadFn, Reading, Signature, State, Write, WriteFn, Writing,
    operation, read, write,
};
#[cfg(aktor_calls_only)]
#[doc(hidden)]
pub use function::{Page, PageFn, Paging, page};
pub use role::{Allows, Declared, HandleMode, HasRole, NoRole, SameRole, With, Without};
pub use transport::{Borrowed, ReadDispatch, WriteDispatch};

#[doc(hidden)]
pub use crate::message::body::{Reads, Runs};

#[cfg(aktor_threads)]
use crate::{
    listener::Handle,
    message::{self, AktorRequest},
};
use crate::{message::body::Body, operation::AktorOperation};
use core::future::Future;

#[doc(hidden)]
#[derive(Debug)]
pub struct Native<Mode = ()>(core::marker::PhantomData<Mode>);

#[doc(hidden)]
#[derive(Debug)]
pub struct Remote;

#[doc(hidden)]
#[derive(Debug)]
pub struct DataCodec;

#[doc(hidden)]
#[derive(Debug)]
pub struct RemoteCodec<C>(core::marker::PhantomData<fn() -> C>);

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't run this function",
    note = "Check the actor's state type. Derive Pak for the arguments and result of a worker call.",
    note = "A build that only calls, like a page or a remote client, has no body to run on the state itself or on an actor of its own."
)]
pub trait Transport<S, I, O, Role = (), Codec = DataCodec, Mode = Remote> {
    type Request: crate::call::Start;

    fn request(self, operation: AktorOperation, input: I) -> Self::Request;
}
