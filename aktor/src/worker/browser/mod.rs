mod completion;
mod impls;
#[cfg(aktor_worker_server)]
mod inbox;
mod latest;
mod open;
mod port;
#[cfg(aktor_worker_server)]
mod server;
#[cfg(aktor_worker_server)]
mod setup;

pub(crate) use impls::{WorkerControl, opened};
pub use latest::{AktorBrowserLatestResults, AktorWebWorkerLatestSender, WorkerResults};
#[cfg(aktor_worker_server)]
pub use setup::{AktorServe, AktorServeError, AktorServeWithHooks, aktor_serve};

use super::{
    wire::{decode, encode},
    *,
};
use crate::{
    AktorWebWorkerContract, OwnerExit,
    frame::{Payload, PayloadRange},
    js::JsData,
    latest::slot::Sessions,
    message::ReplyStatus,
    operation::AktorOperation,
    panic::{catch, panic_report},
    types::worker_start::Start,
};
use completion::observe;
use core::{future::Future, marker::PhantomData};
use er::*;
#[cfg(aktor_worker_server)]
use impls::fatal;
use pakke::{Encode, Pak, same_program::Sent};
use port::Port;
#[cfg(feature = "web_worker_server")]
use std::sync::Arc;
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::{Rc, Weak},
};
use tokio::sync::{oneshot, watch};
use wasm_bindgen::closure::Closure;
use web_sys::{Event, MessageEvent};

/// How a worker's error starts when its Wasm can't say anything itself anymore.
const WASM_IS_DEAD: &str = "Aktor: this worker's Wasm is broken\n";

type Encoder<T> = fn(&T) -> Result<Sent, String>;
type Decoder<T> = fn(&[u8]) -> Result<T, WireFailure>;

#[track_caller]
fn codec<T>(run: impl FnOnce() -> Result<T, String>) -> ErResult<T, WorkerCause> {
    match catch(run) {
        Ok(result) => result.er(WorkerCause::codec),
        Err(payload) => er_bail!(WorkerCause::Codec, panic_report(payload)),
    }
}

fn decode_output<C: Codec<T>, T>(bytes: &[u8]) -> Result<T, WireFailure> {
    match codec(|| C::decode_same_program(bytes)) {
        Ok(value) => Ok(value),
        Err(error) => Err(WireFailure::from_tree(error)),
    }
}

type Answer = Box<
    dyn FnOnce(
        Result<Payload<'static>, WireFailure>,
        &dyn Fn(WireFailure) -> WireFailure,
    ) -> Option<WireFailure>,
>;

#[derive(Clone)]
pub(crate) struct ReadyFailure {
    reason: crate::AktorStartReason,
    pub(crate) error: WireFailure,
    evidence: crate::InitState,
}

pub struct AktorWebWorker<S: AktorWebWorkerContract, R = ()> {
    role: PhantomData<fn() -> R>,
    opened: Rc<Cell<Option<<S::Start as Start>::Ready>>>,
    inner: Rc<Inner>,
}

#[must_use = "await the request or push it"]
pub struct AktorWebWorkerRequest<S, I, O, Role = ()> {
    state: PhantomData<fn() -> (S, Role)>,
    operation: AktorOperation,
    pending: Option<(Rc<Inner>, I)>,
    encoder: Encoder<I>,
    decoder: Decoder<O>,
    reply: AktorWebWorkerReply<O>,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorWebWorkerReply<O> {
    response: Option<(u64, oneshot::Receiver<O>)>,
    inner: Weak<Inner>,
    runner: Option<(crate::AktorKillSwitch, Rc<str>)>,
    status: ReplyStatus,
    dead: crate::turn::DeadCall,
}

struct WorkerTransport {
    worker: web_sys::Worker,
    port: Rc<Port>,
    _message: Closure<dyn FnMut(MessageEvent)>,
    _error: Closure<dyn FnMut(Event)>,
}

struct Work {
    operation: AktorOperation,
    job: Job,
}

enum Job {
    Call {
        input: Option<Payload<'static>>,
        answer: Option<Answer>,
        place: Place,
    },
    // Empty while the user's encoder runs, it can call this worker again.
    Latest(Option<Rc<dyn latest::Service>>),
}

// Sorted by id. In the queue a push can pass a call waiting for a place.
#[derive(Default)]
struct Outstanding(VecDeque<(u64, Work)>);

#[derive(Clone, Copy)]
enum Place {
    Awaited,
    Pushed,
    Latest,
}

/// An awaited call needs one of the `capacity` places to get in and gives it back when it starts, a push or a latest
/// input gets in right away.
#[derive(Default)]
struct Queue {
    line: VecDeque<(u64, Place)>,
    places_taken: usize,
    waiting_for_a_place: VecDeque<u64>,
    latest: usize,
    watch: crate::report::PushWatch,
}

enum End {
    Waiting(Option<String>),
    Returned(Result<(), WireFailure>),
}

struct Inner {
    transport: RefCell<Option<WorkerTransport>>,
    outstanding: RefCell<Outstanding>,
    queue: RefCell<Queue>,
    active: Cell<Option<u64>>,
    executing: Cell<bool>,
    says_started: Cell<bool>,

    pump_held: Cell<bool>,
    shutdown_sent: Cell<bool>,
    next: Cell<u64>,
    closed: Cell<bool>,
    failed: Cell<bool>,

    accepted: Cell<bool>,
    stuck: crate::AktorStuck,
    uncertain: RefCell<Vec<Work>>,
    failure: RefCell<Option<WireFailure>>,
    init_entered: Cell<bool>,
    panic_posted: Cell<bool>,
    /// The worker cut itself at its deadline, and that can reach us before our own timer.
    past_grace: Cell<bool>,
    capacity: usize,
    name: Rc<str>,
    group: crate::AktorKillSwitch,
    runner: bool,
    sessions: Sessions,
    ready: watch::Sender<Option<Result<(), ReadyFailure>>>,
    finished: watch::Sender<Option<Result<(), WireFailure>>>,
    retirement: watch::Sender<Option<OwnerExit>>,
    end: watch::Sender<End>,
    retained: RefCell<Option<Rc<Inner>>>,
}

#[cfg(aktor_worker_server)]
impl<P> Incoming<P> {
    fn unexpected(self, expected: &str) -> WorkerCause {
        let (message, operation) = match self {
            Self::Call { operation, .. } => ("Call", Some(operation.into_owned())),
            Self::GaveUp { .. } => ("GaveUp", None),
            Self::Shutdown { .. } => ("Shutdown", None),
            Self::Initialize { .. } => ("Initialize", None),
            Self::Closing => ("Closing", None),
        };

        WorkerCause::unexpected_message(message, expected, operation)
    }
}
impl<P> Incoming<P> {
    fn payload(&self) -> Option<&P> {
        match self {
            Self::Call { input, .. } | Self::Initialize { config: input, .. } => Some(input),
            Self::Closing | Self::GaveUp { .. } | Self::Shutdown { .. } => None,
        }
    }
}

impl<P> Outgoing<P> {
    fn payload(&self) -> Option<&P> {
        match self {
            Self::Ready { payload, .. }
            | Self::SetupFailed {
                data: Some(payload),
                ..
            }
            | Self::Answer {
                output: Ok(payload),
                ..
            } => Some(payload),
            _ => None,
        }
    }
}
#[cfg(aktor_worker_server)]
impl Outgoing {
    fn setup_failed(mut error: WireFailure) -> Self {
        let data = error.data.take();
        Self::SetupFailed { error, data }
    }
}

/// `Configure` and `InitNotRun` start with these two in every version, the rest can have other bytes.
fn worker_version(bytes: &[u8]) -> Option<u32> {
    match bytes {
        [0 | 7, version @ ..128, ..] => Some(u32::from(*version)),
        _ => None,
    }
}

#[derive(Er)]
struct ForeignMessageErr {
    data: JsData,
}
#[track_caller]
fn read_frame<T: Pak>(
    port: &Port,
    event: &MessageEvent,
    payload: impl FnOnce(&T) -> Option<&PayloadRange>,
    version: impl FnOnce(&[u8]) -> Option<u32>,
) -> ErResult<(T, Payload<'static>), WorkerCause> {
    let Some(bytes) = port.read(event) else {
        let data = event.data();
        let kind = data.js_typeof().as_string().unwrap_or_default();

        er_bail!(
            WorkerCause::unexpected_message(kind, "ArrayBuffer", None),
            ForeignMessageErr::new(data)
        );
    };
    let Frame { message, secret } = match decode::<Frame<T>>(&bytes).er(WorkerCause::codec) {
        Ok(frame) => frame,
        Err(error) => {
            // Only the message could've told us if there's a secret in it.
            port.wipe(event);
            let bytes = Payload::from(bytes).secret(true);

            match version(&bytes) {
                Some(version) if version != VERSION => {
                    er_bail!(WorkerCause::version(VERSION, version), error)
                }
                Some(_) | None => return Err(error),
            }
        }
    };
    if secret {
        port.wipe(event);
    }

    let bytes = match payload(&message) {
        Some(range) => range.own(bytes).er(WorkerCause::codec)?,
        None => Payload::from(bytes),
    };

    Ok((message, bytes.secret(secret)))
}

impl WireFailure {
    fn discard_payload(mut self) -> Self {
        self.data = None;
        self
    }
}
