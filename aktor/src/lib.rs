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
mod lock;
#[cfg(all(feature = "std", any(aktor_shared_group, feature = "local")))]
mod panic;
mod report;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub(crate) use report::{AktorFailureInput, AktorStartReason};
pub mod types;
pub use types::*;

pub mod prelude {
    pub use crate::*;
}

#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "wasm_browser_workers",
    feature = "browser_local"
))]
pub mod timeout;
#[cfg(aktor_browser)]
pub use timeout::{
    AktorThreadState, aktor_browser_frames, aktor_browser_sleep, aktor_browser_yield,
};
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

#[path = "call/request.rs"]
mod request;
#[cfg(all(feature = "std", any(aktor_main_turn, feature = "local")))]
#[path = "call/turn.rs"]
mod turn;

pub mod call;
pub use call::AktorCall;
#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
pub mod cross_core;
#[cfg(any(
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
pub use cross_core::{
    AktorCrossCore, AktorCrossCoreLatestResults, AktorCrossCoreLatestSender, AktorCrossCoreReply,
    AktorCrossCoreRequest,
};
pub mod data;
#[cfg(feature = "embassy")]
pub mod embassy;
#[cfg(feature = "embassy")]
pub use embassy::{AktorEmbassy, AktorEmbassyReply, AktorEmbassyRequest};
#[cfg(aktor_dedicated)]
pub mod executor;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
pub mod threads;
#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
pub use threads::{
    AktorBrowserThread, AktorBrowserThreadError, AktorHandOver, AktorThreadBody, AktorThreadClosed,
    AktorThreadError, AktorThreadOwner, AktorThreadStop, aktor_browser_thread,
    aktor_browser_thread_tied,
    audio::{
        AktorAudioWorkletError, AktorAudioWorkletOwner, AktorBrowserAudioWorklet,
        aktor_browser_audio_worklet,
    },
};

pub mod latest;
pub mod samples;
pub mod slot;
pub use samples::{AktorSampleRead, AktorSampleReader, AktorSampleWriter, aktor_samples};
#[cfg(aktor_browser)]
pub use setup::runner::AktorLatestResults;
#[cfg(aktor_shared_group)]
pub use setup::runner::{
    AktorApp, AktorRunner, AktorRunnerActors, AktorRunnerAnswer, AktorRunnerEnded,
    AktorRunnerError, AktorRunnerHandle, AktorRunnerOwner, AktorRunnerRequest, AktorRunnerResult,
    AktorRunnerSending, AktorRunnerSetup, AktorRunnerStarting, aktor_run,
};
#[cfg(any(aktor_dedicated, aktor_browser_local))]
pub use setup::{AktorWorkNew, AktorWorkWithEnd};
pub use slot::{
    AktorAudioSettings, AktorBell, AktorNewest, AktorRinger, AktorSlot, AktorWait,
    aktor_audio_settings, aktor_slot, aktor_slot_with,
};

#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod owner_tasks;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
pub use owner_tasks::aktor_spawn_local;
#[cfg(any(aktor_dedicated, feature = "bevy"))]
pub use owner_tasks::{AktorOwnerTask, aktor_spawn};
#[cfg(aktor_stopping)]
mod stopping;
#[cfg(aktor_stopping)]
pub use stopping::{AktorStopGuard, AktorStopping, aktor_stopping};
#[cfg(aktor_dedicated)]
pub mod listener;
#[cfg(feature = "local")]
pub mod local;
#[cfg(feature = "local")]
pub use local::{
    AktorCustomCall, AktorInbox, AktorLocal, AktorLocalJob, AktorLocalLatestResults,
    AktorLocalLatestSender, AktorLocalReply, AktorLocalRequest,
};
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
#[cfg(aktor_dedicated)]
pub use message::{AktorLatestResults, AktorLatestSender, AktorReply, AktorRequest};
pub mod operation;
pub use operation::AktorOperation;
#[cfg(all(
    any(feature = "tokio", feature = "std_thread"),
    not(target_family = "wasm")
))]
mod owner;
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
#[cfg(any(aktor_shared_group, feature = "local"))]
pub mod setup;
#[cfg(any(aktor_shared_group, feature = "local"))]
mod start_context;
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub mod task;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(aktor_shared_group)]
pub use setup::AktorDefinition;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use setup::{AktorActors, AktorClosed, AktorRole, AktorStarting, aktor_start};
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub use task::{AktorTask, AktorTaskReply, AktorTaskRequest, AktorTaskState};
mod waker;
#[cfg(feature = "transport")]
pub mod worker;
#[cfg(feature = "transport")]
pub use worker::AktorWorkerOptions;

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
pub use worker::{AktorServe, AktorServeError, AktorServeWithHooks, aktor_serve};
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use worker::{AktorWorker, AktorWorkerLatestSender, AktorWorkerReply, AktorWorkerRequest};
