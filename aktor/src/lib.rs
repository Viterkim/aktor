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
    any(feature = "wasm_browser_workers", aktor_browser_threads)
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

#[cfg(any(aktor_browser, feature = "embassy", all(test, feature = "tokio")))]
pub mod timeout;
#[cfg(aktor_browser)]
pub use timeout::{
    AktorThreadState, aktor_browser_frames, aktor_browser_sleep, aktor_browser_yield,
};

#[cfg(aktor_shared_group)]
pub mod group;
#[cfg(aktor_shared_group)]
pub use group::AktorGroup;
#[cfg(aktor_shared_group)]
pub(crate) use group::AktorKillSwitch;

#[cfg(all(feature = "std", any(aktor_main_turn, feature = "local")))]
#[path = "call/turn.rs"]
mod turn;

pub mod call;
pub use call::AktorCall;
#[cfg(aktor_cross_core)]
pub mod cross_core;
#[cfg(aktor_cross_core)]
pub use cross_core::{
    AktorCrossCore, AktorCrossCoreLatestResults, AktorCrossCoreLatestSender, AktorCrossCoreReply,
    AktorCrossCoreRequest,
};
#[doc(hidden)]
#[cfg(feature = "transport")]
pub mod frame;
pub use pakke::{self, Pak};
#[cfg(feature = "embassy")]
pub mod embassy;
#[cfg(feature = "embassy")]
pub use embassy::{AktorEmbassy, AktorEmbassyReply, AktorEmbassyRequest};
#[cfg(aktor_dedicated)]
pub mod executor;
#[cfg(all(aktor_browser_threads, target_os = "unknown"))]
pub mod threads;
#[cfg(all(aktor_browser_threads, target_os = "unknown"))]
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
#[cfg(aktor_dedicated)]
pub use setup::runner::AktorRunnerOf;
#[cfg(aktor_shared_group)]
pub use setup::runner::{
    AktorApp, AktorRunner, AktorRunnerAnswer, AktorRunnerEnded, AktorRunnerError,
    AktorRunnerHandle, AktorRunnerRequest,
};
#[cfg(any(aktor_dedicated, aktor_browser_local))]
pub use setup::runner::{AktorRunnerResult, AktorWorkHandle};
#[cfg(any(aktor_dedicated, aktor_browser_local))]
pub use setup::{AktorWorkNew, AktorWorkWithEnd};
pub use slot::{
    AktorAudioSettings, AktorBell, AktorNewest, AktorRinger, AktorSlot, AktorWait,
    aktor_audio_settings, aktor_slot, aktor_slot_with,
};

#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod owner_tasks;
#[cfg(aktor_dedicated)]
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
#[cfg(aktor_dedicated)]
mod owner;
#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod queue;
#[cfg(any(aktor_dedicated, feature = "bevy"))]
mod serve;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub mod setup;
#[cfg(any(aktor_shared_group, feature = "local"))]
mod start_context;
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub mod task;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use setup::{AktorClosed, AktorMainGiven, AktorMainStarting, AktorRole, aktor_main};
#[cfg(aktor_shared_group)]
pub use setup::{
    AktorDefinition, AktorMainSetup, AktorRunnerGiven, AktorRunnerSetup, AktorRunnerStarting,
    AktorTryDefinition, aktor_runner,
};
#[cfg(feature = "local")]
pub use setup::{AktorLocalDefinition, AktorLocalMainSetup, AktorLocalTryDefinition};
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
#[cfg(aktor_dedicated)]
#[doc(inline)]
pub use owner::Aktor;

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
pub use setup::{AktorWorkerNew, AktorWorkerOpened};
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
