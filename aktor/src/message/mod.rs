#[cfg(any(aktor_shared_group, feature = "local"))]
mod error;
#[cfg(aktor_dedicated)]
mod native;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use error::{AktorStateError, AktorStateResult, consumed};
#[cfg(aktor_dedicated)]
pub use native::*;

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub use crate::delivery::{
    RemoteCause, RemoteDeliveryCause, RemoteDeliveryError, RemoteOutcome, RemoteRejection,
};

pub type LocalFuture<'a, O> = Pin<Box<dyn Future<Output = O> + 'a>>;

#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub type ForwardError = (
    (crate::delivery::RemoteDeliveryError, alloc::string::String),
    Option<crate::FailureId>,
);
