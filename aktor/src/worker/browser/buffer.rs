#[cfg(feature = "wasm_browser_worker_server")]
use super::Outgoing;
use super::{AktorData, Incoming, JsData, PayloadRange, WorkerCause, encode_value};
use er::*;
use js_sys::{ArrayBuffer, Uint8Array};
use std::cell::RefCell;
use wasm_bindgen::prelude::*;

pub const MIN_REUSE: usize = 4096;

#[wasm_bindgen(inline_js = "
export function transfer_buffer(length, capacity) {
    if (capacity > 0 && typeof ArrayBuffer.prototype.resize === 'function') {
        try {
            return new ArrayBuffer(length, { maxByteLength: capacity });
        } catch (_) {
        }
    }

    return new ArrayBuffer(length);
}

export function resize_transfer_buffer(buffer, length) {
    if (buffer.byteLength === length) {
        return true;
    }

    if (buffer.resizable && length <= buffer.maxByteLength) {
        buffer.resize(length);

        return true;
    }

    return false;
}

export function transfer_capacity(buffer) {
    return buffer.resizable ? buffer.maxByteLength : buffer.byteLength;
}
")]
extern "C" {
    #[wasm_bindgen(catch)]
    fn transfer_buffer(length: usize, capacity: usize) -> Result<ArrayBuffer, JsValue>;
    #[wasm_bindgen(catch)]
    fn resize_transfer_buffer(buffer: &ArrayBuffer, length: usize) -> Result<bool, JsValue>;
    fn transfer_capacity(buffer: &ArrayBuffer) -> f64;
}

// Large call buffers come back with the reply. Control messages leave the cache alone.
pub struct Buffers {
    cached: RefCell<Option<(ArrayBuffer, f64)>>,
    limit: usize,
}
#[derive(Er)]
enum WriteBufferErr {
    Resize(JsData),
    Allocate(JsData),
}
impl Buffers {
    pub fn new(byte_budget: usize) -> Self {
        Self {
            cached: RefCell::new(None),
            limit: byte_budget.min(8 * 1024 * 1024),
        }
    }

    fn allocate(&self, len: usize) -> ErResult<ArrayBuffer, WriteBufferErr> {
        let cached = self.cached.borrow_mut().take();
        if let Some((buffer, capacity)) = cached {
            if len <= capacity as usize
                && resize_transfer_buffer(&buffer, len).er_val(WriteBufferErr::resize)?
            {
                return Ok(buffer);
            }
            self.retain(buffer);
        }

        let capacity = if (MIN_REUSE..=self.limit).contains(&len) {
            len.next_power_of_two().min(self.limit)
        } else {
            0
        };

        transfer_buffer(len, capacity).er_val(WriteBufferErr::allocate)
    }

    pub fn retain(&self, buffer: ArrayBuffer) {
        let capacity = transfer_capacity(&buffer);

        if capacity < MIN_REUSE as f64 || capacity > self.limit as f64 {
            return;
        }

        let previous = {
            let mut cached = self.cached.borrow_mut();

            if cached
                .as_ref()
                .is_some_and(|(_, previous)| *previous > capacity)
            {
                return;
            }

            cached.replace((buffer, capacity))
        };

        drop(previous);
    }

    pub fn clear(&self) {
        let cached = self.cached.borrow_mut().take();
        drop(cached);
    }
}

#[derive(Er)]
pub(super) enum PrepareErr {
    Encode,
    Buffer,
}
pub(super) fn incoming(frame: &Incoming, buffers: &Buffers) -> ErResult<ArrayBuffer, PrepareErr> {
    match frame {
        Incoming::Call {
            id,
            operation,
            input,
        } => {
            let header = Incoming::Call {
                id: *id,
                operation: operation.clone(),
                input: input.len(),
            };
            prepare(&header, input, None, Some(buffers))
        }
        Incoming::Initialize { config } => {
            let header = Incoming::Initialize {
                config: config.len(),
            };
            prepare(&header, config, None, None)
        }
        Incoming::Closing | Incoming::Shutdown { .. } => prepare(frame, &[], None, None),
    }
}

#[cfg(feature = "wasm_browser_worker_server")]
pub(super) fn outgoing(
    frame: &Outgoing,
    buffers: Option<&Buffers>,
) -> ErResult<ArrayBuffer, PrepareErr> {
    let (header, bytes) = match frame {
        Outgoing::Answer {
            id,
            output: Ok(bytes),
        } => (
            Outgoing::Answer {
                id: *id,
                output: Ok(PayloadRange::for_header(bytes.len())),
            },
            bytes,
        ),
        Outgoing::Ready {
            payload,
            version,
            build,
            options,
        } => (
            Outgoing::Ready {
                payload: PayloadRange::for_header(payload.len()),
                version: *version,
                build: build.clone(),
                options: options.clone(),
            },
            payload,
        ),
        _ => return prepare(frame, &[], None, buffers),
    };

    prepare(&header, bytes, header.payload(), buffers)
}

fn prepare<T: AktorData>(
    frame: &T,
    payload: &[u8],
    range: Option<&PayloadRange>,
    reusable: Option<&Buffers>,
) -> ErResult<ArrayBuffer, PrepareErr> {
    let header = crate::worker::wire::codec(encode_value(frame), PrepareErr::encode)?;
    let len = header.len() + payload.len();
    let buffer = match reusable {
        Some(buffers) => buffers.allocate(len).er(PrepareErr::buffer)?,
        None if payload.is_empty() => return Ok(Uint8Array::from(header.as_slice()).buffer()),
        None => transfer_buffer(len, 0)
            .er_val(WriteBufferErr::allocate)
            .er(PrepareErr::buffer)?,
    };

    let mut at = 0;
    let (prefix, suffix) = header.split_at(range.map_or(header.len(), PayloadRange::start));
    let view = Uint8Array::new(&buffer);
    for part in [prefix, payload, suffix] {
        if !part.is_empty() {
            let end = at + part.len() as u32;
            view.subarray(at, end).copy_from(part);
            at = end;
        }
    }
    Ok(buffer)
}

pub(super) fn transfer(buffer: &ArrayBuffer) -> bool {
    transfer_capacity(buffer) >= MIN_REUSE as f64
}

impl PrepareErr {
    pub(super) fn cause(&self) -> WorkerCause {
        match self {
            Self::Encode => WorkerCause::Codec,
            Self::Buffer => WorkerCause::Transport,
        }
    }
}
