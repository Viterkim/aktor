#![deny(unsafe_code)]
#![cfg_attr(not(feature = "std"), no_std)]
#![doc = include_str!("../docs/examples.md")]
#![doc = include_str!("../docs/good-and-bad.md")]

extern crate alloc;
extern crate self as aktor;

mod impls;
#[cfg(all(
    target_family = "wasm",
    target_os = "unknown",
    any(
        feature = "wasm_browser_workers",
        all(feature = "wasm_threads", target_feature = "atomics")
    )
))]
mod js;
#[cfg(all(
    feature = "std",
    any(
        feature = "local",
        feature = "tokio",
        all(feature = "std_thread", not(target_family = "wasm"))
    )
))]
mod panic;
mod report;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use report::{AktorFailureInput, AktorStartReason};
pub mod types;
pub use types::*;

#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "wasm_browser_workers",
    feature = "browser_local"
))]
pub mod timeout;
#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "wasm_browser_workers",
    feature = "browser_local"
))]
pub use timeout::{AktorTimeout, AktorTimeoutError};

#[cfg(aktor_shared_group)]
pub mod group;
#[cfg(aktor_shared_group)]
pub use group::AktorGroup;
#[cfg(aktor_shared_group)]
pub(crate) use group::AktorKillSwitch;

#[cfg(aktor_main_turn)]
#[path = "call/turn.rs"]
mod turn;

pub mod call;
#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
pub mod cross_core;
pub mod data;
#[cfg(feature = "embassy")]
pub mod embassy;
#[cfg(aktor_dedicated)]
pub mod executor;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
pub mod threads;

pub mod latest;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub use setup::AktorWork;
#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub use setup::runner::{
    AktorApp, AktorRunner, AktorRunnerActors, AktorRunnerEnded, AktorRunnerHandle,
    AktorRunnerOwner, AktorRunnerResult, AktorRunnerSetup, AktorRunnerStarting, aktor_run,
};

#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod owner_tasks;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub use owner_tasks::aktor_spawn_local;
#[cfg(any(aktor_dedicated, feature = "bevy"))]
pub use owner_tasks::{
    AktorOwnerTask, AktorStopGuard, AktorStopping, aktor_retire, aktor_spawn, aktor_stopping,
};
#[cfg(aktor_dedicated)]
pub mod listener;
#[cfg(feature = "local")]
pub mod local;
#[cfg(feature = "local")]
pub use local::{AktorCustomCall, AktorInbox};
#[cfg(any(
    feature = "local",
    feature = "tokio",
    feature = "std_thread",
    all(feature = "remote", unix, not(target_family = "wasm")),
    all(test, feature = "transport")
))]
mod delivery;
pub mod dispatch;
pub mod message;
#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
pub use delivery::AktorDeliveryError;
pub mod operation;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub mod owner;
#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod queue;
#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    feature = "bevy"
))]
mod serve;
#[cfg(any(
    feature = "local",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub mod setup;
#[cfg(any(
    feature = "local",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
mod start_context;
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub mod task;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub use setup::AktorDefinition;
#[cfg(any(
    feature = "local",
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
pub use setup::{AktorActors, AktorClosed, AktorRole, AktorStarting, aktor_start};
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub use task::{AktorTask, AktorTaskState};
#[cfg(feature = "transport")]
pub mod worker;

#[cfg(feature = "testing")]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_testing {
    ($($item:item)*) => { $($item)* };
}

#[cfg(not(feature = "testing"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_testing {
    ($($item:tt)*) => {};
}

#[cfg(not(feature = "transport"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_register {
    ($($operation:tt)*) => {};
}

#[cfg(not(all(
    target_family = "wasm",
    feature = "wasm_browser_workers",
    not(feature = "wasm_browser_worker_server")
)))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_body {
    (body { $($body:tt)* } page { $($page:tt)* }) => { $($body)* };
    ($($body:tt)*) => { $($body)* };
}

#[cfg(all(
    target_family = "wasm",
    feature = "wasm_browser_workers",
    not(feature = "wasm_browser_worker_server")
))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_body {
    (body { $($body:tt)* } page { $($page:tt)* }) => { $($page)* };
    ($($body:tt)*) => {};
}

#[cfg(feature = "macros")]
#[doc(inline)]
pub use aktor_macros::AktorData;
#[cfg(feature = "macros")]
#[doc(inline)]
pub use aktor_macros::aktor;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
#[doc(inline)]
pub use owner::Aktor;

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use setup::{AktorGroupMember, AktorWorkerNew};
#[cfg(all(
    feature = "wasm_browser_worker_server",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use worker::{AktorReady, AktorServe};
