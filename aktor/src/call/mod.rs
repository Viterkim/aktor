#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
mod browser;
#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
mod cross_core;
mod impls;
#[cfg(feature = "local")]
mod local;
#[cfg(aktor_dedicated)]
mod native;
#[cfg(feature = "remote")]
mod retry;
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
mod task;

#[cfg(feature = "remote")]
pub use crate::request::RetryRequest;
pub use crate::request::{CastRequest, PushRequest, SendRequest, TimeoutRequest};
#[cfg(feature = "remote")]
pub use retry::Retried;

// Macro output compiles in the user's crate, so this checks aktor's remote feature.
#[doc(hidden)]
#[macro_export]
#[cfg(feature = "remote")]
macro_rules! __aktor_remote {
    ($($item:item)*) => { $($item)* };
}

#[doc(hidden)]
#[macro_export]
#[cfg(not(feature = "remote"))]
macro_rules! __aktor_remote {
    ($($item:item)*) => {};
}

use crate::{latest::Factory, operation::AktorOperation};
use core::future::IntoFuture;

/// The call returned by an #[aktor] function. Use `.into_future()` to pin or poll it yourself.
#[must_use = "await the call, send or push it, or make a latest session"]
pub struct AktorCall<T, I, R, L = ()> {
    target: T,
    input: I,
    request: fn(T, I, AktorOperation) -> R,
    factory: L,
    operation: AktorOperation,
}
