#[doc(hidden)]
pub mod body;
#[cfg(any(aktor_threads, aktor_task))]
#[doc(hidden)]
pub mod completion;
#[cfg(aktor_threads)]
mod native;

#[cfg(aktor_threads)]
pub use native::*;

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};

#[cfg(aktor_remote)]
pub use crate::delivery::AktorDeliveryOutcome;

pub type LocalFuture<'a, O> = Pin<Box<dyn Future<Output = O> + 'a>>;

#[cfg(any(aktor_main_turn, aktor_cross_core))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplyStatus {
    Waiting,
    Lost,
    Taken,
}

#[cfg(aktor_remote)]
pub type ForwardError = (
    (AktorDeliveryOutcome, alloc::string::String),
    Option<crate::FailureId>,
);

pub(crate) fn consumed() -> ! {
    panic!("actor request output already consumed")
}
