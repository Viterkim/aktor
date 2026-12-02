mod buffer;
mod completion;
mod impls;
mod latest;
mod open;
#[cfg(feature = "wasm_browser_worker_server")]
mod server;
#[cfg(feature = "wasm_browser_worker_server")]
mod setup;

pub use impls::{WorkerRequestCast, WorkerRequestSend};
pub(crate) use impls::{opened, retirement_signal};
pub use latest::{LatestResults, LatestSender, runner_results};
#[cfg(feature = "wasm_browser_worker_server")]
pub use setup::{AktorReady, AktorServe, ServeFailure, serve_setup};

use super::*;
use crate::{
    AktorWorkerContract, OwnerExit,
    data::{
        AktorData, decode_value, encode_value,
        frame::{Payload, PayloadRange},
    },
    message::LocalFuture,
    operation::Operation,
};
use buffer::Buffers;
use completion::observe;
use core::{future::Future, marker::PhantomData};
use er::*;
#[cfg(feature = "wasm_browser_worker_server")]
use impls::fatal;
use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, VecDeque},
    rc::{Rc, Weak},
    sync::Arc,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use wasm_bindgen::closure::Closure;
use web_sys::{Event, MessageEvent};

type Encoder<T> = fn(&T) -> Result<Vec<u8>, crate::data::DataError>;
type Decoder<T> = fn(&[u8]) -> Result<T, WireFailure>;

fn decode_output<C: Codec<T>, T>(bytes: &[u8]) -> Result<T, WireFailure> {
    Ok(crate::worker::wire::codec(C::decode(bytes), || {
        WorkerError::new(WorkerCause::Codec)
    })?)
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

pub struct Worker<C: AktorWorkerContract, S = <C as AktorWorkerContract>::State> {
    state: PhantomData<fn() -> S>,
    opened: Rc<Cell<Option<C::Ready>>>,
    inner: Rc<Inner>,
}

#[must_use = "await the request, or explicitly send or cast it"]
pub struct WorkerRequest<S, I, O, Role = ()> {
    sender: Option<Rc<Inner>>,
    runner: Option<(crate::AktorKillSwitch, Rc<str>)>,
    dead: crate::turn::DeadCall,
    state: PhantomData<fn() -> (S, Role)>,
    operation: Operation,
    input: Option<I>,
    encoded: Option<Vec<u8>>,
    encoder: Encoder<I>,
    decoder: Decoder<O>,
    admission: Option<
        LocalFuture<'static, Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), WireFailure>>,
    >,
    reply: Option<WorkerReply<O>>,
    stopped: bool,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct WorkerReply<O> {
    response: oneshot::Receiver<O>,
    inner: Weak<Inner>,
    runner: Option<(crate::AktorKillSwitch, Rc<str>)>,
    id: u64,
    status: crate::turn::ReplyStatus,
    dead: crate::turn::DeadCall,
}

type Callback<Event> = RefCell<Option<Closure<dyn FnMut(Event)>>>;

struct Work {
    operation: Operation,
    answer: Option<Answer>,
    input: Option<Incoming>,
    service: Option<Box<dyn latest::Service>>,
    _count: Option<OwnedSemaphorePermit>,
    _bytes: Option<OwnedSemaphorePermit>,
}

enum End {
    Waiting,
    Returned(Result<(), WireFailure>),
    Unconfirmed,
}

struct Inner {
    /// `None` for a worker that never launched, every call on it fails.
    worker: Option<web_sys::Worker>,
    outstanding: RefCell<HashMap<u64, Work>>,
    queue: RefCell<VecDeque<u64>>,
    active: Cell<Option<u64>>,
    executing: Cell<bool>,

    pump_scheduled: Cell<bool>,
    shutdown_sent: Cell<bool>,
    next: Cell<u64>,
    closed: Cell<bool>,
    failed: Cell<bool>,

    accepted: Cell<bool>,
    stuck: crate::AktorStuck,
    uncertain: RefCell<Vec<Work>>,
    failure: RefCell<Option<WireFailure>>,
    cleanup_pending: Cell<Option<crate::FailureId>>,
    init_entered: Cell<bool>,
    setup_failure_pending: Cell<bool>,
    panic_posted: Cell<bool>,
    options: Options,
    buffers: Buffers,
    initialize: RefCell<Option<Vec<u8>>>,
    name: Rc<str>,
    group: crate::AktorKillSwitch,
    runner: bool,
    sessions: RefCell<Vec<Weak<dyn Fn() -> bool>>>,
    prune_at: Cell<usize>,
    count: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    ready: watch::Sender<Option<Result<(), ReadyFailure>>>,
    finished: watch::Sender<Option<Result<(), WireFailure>>>,
    retirement: watch::Sender<Option<OwnerExit>>,
    end: watch::Sender<End>,
    retained: RefCell<Option<Rc<Inner>>>,
    message: Callback<MessageEvent>,
    error: Callback<Event>,
}

use crate::js::JsData;

#[derive(Er)]
enum ReadFrameErr {
    ExpectedBuffer(JsData),
    Decode,
}
#[cfg(feature = "wasm_browser_worker_server")]
impl<P> Incoming<P> {
    fn payload(&self) -> Option<&P> {
        match self {
            Self::Call { input, .. } | Self::Initialize { config: input } => Some(input),
            Self::Closing | Self::Shutdown { .. } => None,
        }
    }
}

impl<P> Outgoing<P> {
    fn payload(&self) -> Option<&P> {
        match self {
            Self::Ready { payload, .. }
            | Self::Answer {
                output: Ok(payload),
                ..
            } => Some(payload),
            _ => None,
        }
    }
}

fn read_frame<T: AktorData>(
    event: MessageEvent,
    payload: impl FnOnce(&T) -> Option<&PayloadRange>,
) -> ErResult<(T, Payload<'static>, js_sys::ArrayBuffer), ReadFrameErr> {
    use wasm_bindgen::JsCast;

    let buffer = event
        .data()
        .dyn_into::<js_sys::ArrayBuffer>()
        .er_val(ReadFrameErr::expected_buffer)?;
    let bytes = js_sys::Uint8Array::new(&buffer).to_vec();
    let frame = crate::worker::wire::codec(decode_value(&bytes), ReadFrameErr::decode)?;

    let bytes = match payload(&frame) {
        Some(range) => crate::worker::wire::codec(range.own(bytes), ReadFrameErr::decode)?,
        None => Payload::default(),
    };

    Ok((frame, bytes, buffer))
}
impl ReadFrameErr {
    fn cause(&self) -> WorkerCause {
        match self {
            Self::ExpectedBuffer(_) => WorkerCause::Protocol,
            Self::Decode => WorkerCause::Codec,
        }
    }
}

impl WireFailure {
    fn discard_payload(mut self) -> Self {
        self.error.data = None;
        self
    }
}
