#[cfg(any(aktor_shared_group, feature = "local"))]
mod error;
#[cfg(aktor_dedicated)]
mod native;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use error::consumed;
#[cfg(aktor_dedicated)]
pub use native::*;

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};
use er::*;

#[derive(Clone, Copy, Er, PartialEq, Eq)]
pub enum AktorStateError {
    NotStarted,
    ZeroCapacity,
    CapacityTooLarge,
    Closed,
}

pub type AktorStateResult<T> = Result<T, AktorStateError>;

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub use crate::delivery::{
    RemoteCause, RemoteDeliveryCause, RemoteDeliveryError, RemoteOutcome, RemoteRejection,
};

pub type LocalFuture<'a, O> = Pin<Box<dyn Future<Output = O> + 'a>>;

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
/// A Unix remote server translates failed delivery into a peer response.
pub type ForwardError = (
    (crate::delivery::RemoteDeliveryError, alloc::string::String),
    Option<crate::FailureId>,
);
