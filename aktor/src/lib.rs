#![deny(unsafe_code)]
#![deny(missing_debug_implementations)]
#![cfg_attr(not(feature = "std"), no_std)]
#![doc = include_str!("../docs/threads-and-tasks.md")]
#![doc = include_str!("../docs/examples.md")]
#![doc = include_str!("../docs/good-and-bad.md")]
#![doc = include_str!("../docs/browser.md")]

extern crate alloc;
extern crate self as aktor;

#[macro_use]
mod shows;

#[doc(hidden)]
pub mod call;
#[doc(hidden)]
pub mod dispatch;
#[doc(hidden)]
#[cfg(feature = "transport")]
pub mod frame;
#[doc(hidden)]
pub mod latest;
#[doc(hidden)]
#[cfg(aktor_threads)]
pub mod listener;
#[doc(hidden)]
pub mod message;
#[doc(hidden)]
pub mod operation;
#[doc(hidden)]
#[cfg(feature = "transport")]
pub mod worker;

#[cfg(feature = "embassy")]
pub mod embassy;
#[cfg(feature = "local")]
pub mod local;
#[cfg(feature = "testing")]
pub mod testing;

#[cfg(aktor_dedicated)]
mod after;
#[cfg(aktor_cross_core)]
mod cross_core;
#[cfg(any(aktor_threads, feature = "bevy", aktor_remote))]
mod delivery;
#[cfg(aktor_dedicated)]
mod executor;
#[cfg(any(aktor_shared_group, aktor_stopping))]
mod few;
#[cfg(aktor_shared_group)]
mod group;
mod impls;
#[cfg(any(aktor_browser_workers, aktor_browser_threads))]
mod js;
#[cfg(all(aktor_shared_group, target_family = "wasm"))]
mod kept;
mod lock;
#[cfg(aktor_threads)]
mod owner;
#[cfg(any(aktor_threads, feature = "bevy"))]
mod owner_tasks;
#[cfg(all(feature = "std", any(aktor_shared_group, feature = "local")))]
mod panic;
#[cfg(any(aktor_threads, feature = "bevy"))]
mod queue;
#[cfg_attr(not(any(aktor_shared_group, feature = "local")), allow(dead_code))]
mod quit;
#[cfg(any(aktor_shared_group, feature = "local"))]
mod report;
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
mod room;
mod samples;
#[cfg(any(aktor_threads, feature = "bevy"))]
mod serve;
#[cfg(any(aktor_shared_group, feature = "local"))]
mod setup;
mod slot;
#[cfg(any(aktor_shared_group, feature = "local"))]
mod start_context;
#[cfg(aktor_stopping)]
mod stopping;
#[cfg(aktor_task)]
mod task;
#[cfg(aktor_browser_threads)]
mod threads;
#[cfg(any(aktor_shared_group, feature = "embassy"))]
mod timeout;
#[cfg(all(feature = "std", any(aktor_main_turn, feature = "local")))]
#[path = "call/turn.rs"]
mod turn;
mod types;
mod waker;
#[cfg(aktor_works)]
mod work;

pub mod prelude {
    pub use crate::*;
}

// rustc prints the first few lines of the cfg when a feature is missing. Keep the feature names here.
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm"))
))]
pub use after::{AktorAfter, aktor_after};
pub use call::AktorCall;
#[cfg(aktor_cross_core)]
pub use cross_core::{AktorCrossCore, AktorCrossCoreLatestResults, AktorCrossCoreReply};
#[cfg(feature = "embassy")]
pub use embassy::{AktorEmbassy, AktorEmbassyReply};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm"))
))]
pub use executor::{aktor_block_for, aktor_block_on};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm"))
))]
pub use group::aktor_on_slow_stop;
pub use latest::AktorLatestOf;
#[cfg(feature = "local")]
pub use local::{
    AktorCustomCall, AktorInbox, AktorLocal, AktorLocalAnswer, AktorLocalLatestResults,
    AktorLocalReply,
};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    all(feature = "browser_threads", target_family = "wasm")
))]
pub use message::AktorReply;
pub use operation::AktorOperation;
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    all(feature = "browser_threads", target_family = "wasm")
))]
#[doc(inline)]
pub use owner::Aktor;
#[cfg(any(aktor_threads, feature = "bevy"))]
pub use owner_tasks::aktor_spawn;
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    all(feature = "browser_threads", target_family = "wasm")
))]
pub use owner_tasks::aktor_spawn_local;
#[cfg(feature = "transport")]
pub use pakke::{self, Pak};
#[cfg(any(aktor_threads, feature = "bevy"))]
pub use queue::latest::AktorLatestResults;
pub use samples::{AktorSampleRead, AktorSampleReader, AktorSampleWriter, aktor_samples};
#[cfg(aktor_browser)]
pub use setup::AktorBrowserLatestResults;
#[cfg(aktor_browser_workers)]
pub use setup::AktorWebWorkerNew;
#[cfg(aktor_works)]
pub use setup::{
    AktorAnswer, AktorGone, AktorOwner, AktorReturn, AktorStops, AktorToApp, AktorWent, AktorWork,
    AktorWorkClosed, AktorWorkEnd, AktorWorkHandle, aktor_open,
};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    all(
        target_family = "wasm",
        any(
            feature = "browser_local",
            feature = "web_workers",
            feature = "web_worker_server"
        )
    )
))]
pub use setup::{
    AktorApp, AktorAppSetup, AktorAtDrop, AktorDefinition, AktorInRunner, AktorMainSetup,
    AktorOnClose, AktorOwnRunnerSetup, AktorRunner, AktorRunnerAnswer, AktorRunnerEnded,
    AktorRunnerSetup, AktorRunnerStarting, AktorTryDefinition, aktor_app, aktor_empty_runner,
    aktor_own_runner, aktor_runner,
};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "local",
    all(
        target_family = "wasm",
        any(feature = "web_workers", feature = "web_worker_server")
    )
))]
pub use setup::{
    AktorClosing, AktorKind, AktorMain, AktorMainStarting, AktorRole, AktorStart, AktorStartError,
    aktor_main,
};
#[cfg(feature = "local")]
pub use setup::{AktorLocalDefinition, AktorLocalMainSetup, AktorLocalTryDefinition};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    all(feature = "browser_threads", target_family = "wasm")
))]
pub use setup::{
    AktorRunnerOf, AktorThreadKind, AktorThreadSetup, aktor_beside, aktor_blocking, aktor_thread,
};
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
pub use setup::{
    AktorTaskKind, AktorTaskSetup, AktorThreadAsyncKind, AktorThreadAsyncSetup, aktor_task,
    aktor_thread_async,
};
#[cfg(all(feature = "browser_threads", target_family = "wasm"))]
pub use setup::{
    AktorTaskKind, AktorTaskSetup, AktorThreadAsyncKind, AktorThreadAsyncSetup, aktor_task,
    aktor_thread_async,
};
#[cfg(all(feature = "browser_local", target_family = "wasm"))]
pub use setup::{AktorTaskLocalKind, AktorTaskLocalSetup, aktor_task_local};
#[cfg(any(aktor_browser, aktor_native_slots, feature = "embassy"))]
pub use slot::AktorInstant;
#[cfg(all(feature = "local", not(aktor_instant)))]
type AktorInstant = ();
pub use slot::{
    AktorAudioSettings, AktorBell, AktorRang, AktorRinger, AktorSlotReader, AktorSlotWriter,
    AktorWait, aktor_audio_settings, aktor_slot, aktor_slot_with,
};
#[cfg(all(
    feature = "std",
    any(not(target_family = "wasm"), aktor_browser_threads)
))]
pub use slot::{aktor_sleep, aktor_sleep_until};
#[cfg(aktor_stopping)]
pub use stopping::{AktorStopGuard, AktorStopping, aktor_stopping};
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
pub use task::{AktorOnTask, AktorOnTaskReply, AktorOnTaskState};
#[cfg(all(feature = "browser_threads", target_family = "wasm"))]
pub use threads::{
    AktorTicket, AktorTicketError, aktor_ticket,
    audio::{
        AktorAudioWorklet, AktorAudioWorkletAnswer, AktorAudioWorkletError,
        AktorAudioWorkletHandle, AktorBrowserAudioWorkletSetup, aktor_browser_audio_worklet,
    },
};
#[cfg(any(aktor_shared_group, feature = "embassy"))]
pub use timeout::{AktorWaited, aktor_wait_for};
#[cfg(aktor_browser)]
pub use timeout::{aktor_browser_frames, aktor_browser_sleep, aktor_browser_yield};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    all(
        target_family = "wasm",
        any(
            feature = "browser_local",
            feature = "web_workers",
            feature = "web_worker_server"
        )
    )
))]
pub use types::AktorProcess;
#[cfg(feature = "std")]
pub use types::aktor_failure_ids;
#[cfg(any(aktor_shared_group, feature = "local"))]
pub use types::{AktorAt, AktorFailure, AktorHow, AktorLimit, AktorPlace, AktorRunning, AktorWhat};
pub use types::{
    AktorAtStop, AktorCloseError, AktorClosed, AktorIfItEnds, AktorMsg, AktorOutput, AktorWentError,
};
#[cfg(any(
    all(feature = "tokio", not(target_family = "wasm")),
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "local",
    all(
        target_family = "wasm",
        any(feature = "web_workers", feature = "web_worker_server")
    )
))]
pub use types::{AktorHooks, AktorInterval, AktorNew, AktorNext, AktorOpened};
#[cfg(feature = "transport")]
pub use types::{AktorWebWorkerContract, AktorWebWorkerStart};
#[cfg(aktor_worker_server)]
pub use worker::{AktorServe, AktorServeError, aktor_serve};
#[cfg(aktor_browser_workers)]
pub use worker::{AktorWebWorker, AktorWebWorkerReply};

#[cfg(feature = "macros")]
#[doc(inline)]
pub use aktor_macros::aktor;

#[cfg(aktor_cross_core)]
#[doc(hidden)]
pub use cross_core::AktorCrossCoreLatestSender;
#[cfg(aktor_shared_group)]
#[doc(hidden)]
pub use group::AktorGroup;
#[cfg(feature = "local")]
#[doc(hidden)]
pub use local::{AktorLocalLatestSender, AktorLocalRequest};
#[cfg(aktor_threads)]
#[doc(hidden)]
pub use message::AktorLatestSender;
#[cfg(any(aktor_shared_group, feature = "local"))]
#[doc(hidden)]
pub use setup::starting::AktorMainGiven;
#[cfg(any(aktor_shared_group, feature = "local"))]
#[doc(hidden)]
pub use types::AktorCloseOutput;
#[cfg(aktor_remote)]
#[doc(hidden)]
pub use types::FailureId;
pub use types::output::AktorDone;

#[cfg(aktor_shared_group)]
use group::AktorKillSwitch;
#[cfg(any(aktor_shared_group, feature = "local"))]
use report::{AktorFailureInput, AktorStartReason};
#[cfg(any(aktor_shared_group, feature = "local"))]
use types::*;

#[cfg(not(feature = "transport"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_register {
    ($($operation:tt)*) => {};
}

#[cfg(not(aktor_worker_page))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_body {
    (body { $($body:tt)* } page { $($page:tt)* }) => { $($body)* };
}

#[cfg(aktor_worker_page)]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_body {
    (body { $($body:tt)* } page { $($page:tt)* }) => { $($page)* };
}

#[cfg(not(aktor_remote_client))]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_remote_body {
    (body { $($body:tt)* } page { $($page:tt)* }) => { $($body)* };
}

#[cfg(aktor_remote_client)]
#[doc(hidden)]
#[macro_export]
macro_rules! __aktor_remote_body {
    (body { $($body:tt)* } page { $($page:tt)* }) => { $($page)* };
}
