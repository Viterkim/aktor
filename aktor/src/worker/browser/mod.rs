mod buffer;
mod completion;
mod impls;
mod latest;
mod open;
#[cfg(feature = "wasm_browser_worker_server")]
mod server;
#[cfg(feature = "wasm_browser_worker_server")]
mod setup;

pub(crate) use impls::{WorkerControl, opened};
pub use impls::{WorkerRequestCast, WorkerRequestSend};
pub use latest::{AktorLatestResults, AktorWorkerLatestSender, WorkerResults};
#[cfg(feature = "wasm_browser_worker_server")]
pub use setup::{AktorServe, AktorServeError, AktorServeWithHooks, aktor_serve};

use super::*;
use crate::{
    AktorWorkerContract, OwnerExit,
    data::{
        AktorData, decode_value, encode_value,
        frame::{Payload, PayloadRange},
    },
    message::LocalFuture,
    operation::AktorOperation,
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
    match crate::worker::wire::codec(C::decode(bytes), || WorkerError::new(WorkerCause::Codec)) {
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

pub struct AktorWorker<C: AktorWorkerContract, S = <C as AktorWorkerContract>::State> {
    state: PhantomData<fn() -> S>,
    opened: Rc<Cell<Option<C::Ready>>>,
    inner: Rc<Inner>,
}

#[must_use = "await the request, push it, send it or cast it"]
pub struct AktorWorkerRequest<S, I, O, Role = ()> {
    sender: Option<Rc<Inner>>,
    runner: Option<(crate::AktorKillSwitch, Rc<str>)>,
    dead: crate::turn::DeadCall,
    state: PhantomData<fn() -> (S, Role)>,
    operation: AktorOperation,
    input: Option<I>,
    encoded: Option<Vec<u8>>,
    encoder: Encoder<I>,
    decoder: Decoder<O>,
    admission: Option<
        LocalFuture<'static, Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), WireFailure>>,
    >,
    reply: Option<AktorWorkerReply<O>>,
    stopped: bool,
}

#[must_use = "await the reply to receive the operation's result"]
pub struct AktorWorkerReply<O> {
    response: Option<(u64, oneshot::Receiver<O>)>,
    inner: Weak<Inner>,
    runner: Option<(crate::AktorKillSwitch, Rc<str>)>,
    status: crate::turn::ReplyStatus,
    dead: crate::turn::DeadCall,
}

struct WorkerTransport {
    worker: web_sys::Worker,
    _message: Closure<dyn FnMut(MessageEvent)>,
    _error: Closure<dyn FnMut(Event)>,
}

struct Work {
    operation: AktorOperation,
    answer: Option<Answer>,
    input: Option<Incoming>,
    service: Option<Box<dyn latest::Service>>,
    _permits: Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
}

enum End {
    Waiting,
    Returned(Result<(), WireFailure>),
}

struct Inner {
    transport: RefCell<Option<WorkerTransport>>,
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
    init_entered: Cell<bool>,
    panic_posted: Cell<bool>,
    options: AktorWorkerOptions,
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
            Self::Call { input, .. } | Self::Initialize { config: input, .. } => Some(input),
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
