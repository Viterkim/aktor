#[cfg(aktor_worker_server)]
use super::Outgoing;
use super::{Encode, Frame, Incoming, JsData, Payload, PayloadRange, WorkerCause, encode};
use er::*;
use wasm_bindgen::prelude::*;
use web_sys::MessageEvent;

#[wasm_bindgen(inline_js = "
const MIN_REUSE = 4096;
const MAX_REUSE = 4 * 1024 * 1024;

export class Port {
    constructor(target) {
        this.target = target;
    }

    post(header, payload, split, secret) {
        const buffer = this.take(header.length + payload.length);
        const view = new Uint8Array(buffer);

        view.set(header.subarray(0, split));
        view.set(payload, split);
        view.set(header.subarray(split), split + payload.length);

        const capacity = buffer.maxByteLength ?? buffer.byteLength;
        try {
            this.target.postMessage(buffer, capacity >= MIN_REUSE ? [buffer] : []);
        } finally {
            // A buffer that went along isn't ours to wipe anymore, `fill` throws on it.
            if (secret && buffer.byteLength > 0) view.fill(0);
        }
    }

    wipe(event) {
        new Uint8Array(event.data).fill(0);
    }

    take(length) {
        const spare = this.spare;

        if (spare?.maxByteLength >= length) {
            this.spare = undefined;
            spare.resize(length);
            return spare;
        }

        if (length >= MIN_REUSE && length <= MAX_REUSE && ArrayBuffer.prototype.resize) {
            const maxByteLength = Math.min(2 ** Math.ceil(Math.log2(length)), MAX_REUSE);

            try {
                return new ArrayBuffer(length, { maxByteLength });
            } catch (_) {
            }
        }

        return new ArrayBuffer(length);
    }

    read(event) {
        const buffer = event.data;

        if (!(buffer instanceof ArrayBuffer)) return;

        const capacity = buffer.resizable ? buffer.maxByteLength : 0;
        if (capacity >= (this.spare?.maxByteLength ?? MIN_REUSE) && capacity <= MAX_REUSE) {
            this.spare = buffer;
        }

        return new Uint8Array(buffer);
    }
}
")]
extern "C" {
    pub type Port;

    #[wasm_bindgen(constructor)]
    pub fn new(target: &JsValue) -> Port;

    #[wasm_bindgen(method, catch)]
    fn post(
        this: &Port,
        header: &[u8],
        payload: &[u8],
        split: usize,
        secret: bool,
    ) -> Result<(), JsValue>;

    #[wasm_bindgen(method)]
    pub fn wipe(this: &Port, event: &MessageEvent);

    #[wasm_bindgen(method)]
    pub fn read(this: &Port, event: &MessageEvent) -> Option<Vec<u8>>;
}

#[derive(Er)]
pub(super) enum SendFrameErr {
    Encode,
    Post(JsData),
}
impl SendFrameErr {
    pub fn cause(&self) -> WorkerCause {
        match self {
            Self::Encode => WorkerCause::Codec,
            Self::Post(_) => WorkerCause::Transport,
        }
    }
}
impl Port {
    pub(super) fn incoming(&self, frame: &Incoming) -> ErResult<(), SendFrameErr> {
        let (header, bytes) = match frame {
            Incoming::Call {
                id,
                operation,
                input,
            } => (
                Incoming::Call {
                    id: *id,
                    operation: operation.clone(),
                    input: PayloadRange::for_header(input.len()),
                },
                input,
            ),
            Incoming::Initialize { config } => (
                Incoming::Initialize {
                    config: PayloadRange::for_header(config.len()),
                },
                config,
            ),
            Incoming::Closing | Incoming::GaveUp { .. } | Incoming::Shutdown { .. } => {
                return self.send(frame, &Payload::default(), None);
            }
        };

        self.send(&header, bytes, header.payload())
    }

    #[cfg(aktor_worker_server)]
    pub(super) fn outgoing(&self, frame: &Outgoing) -> ErResult<(), SendFrameErr> {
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
                says_started,
                payload,
            } => (
                Outgoing::Ready {
                    says_started: *says_started,
                    payload: PayloadRange::for_header(payload.len()),
                },
                payload,
            ),
            Outgoing::SetupFailed {
                error,
                data: Some(bytes),
            } => (
                Outgoing::SetupFailed {
                    error: error.clone(),
                    data: Some(PayloadRange::for_header(bytes.len())),
                },
                bytes,
            ),
            _ => return self.send(frame, &Payload::default(), None),
        };

        self.send(&header, bytes, header.payload())
    }

    fn send<T: Encode>(
        &self,
        message: &T,
        payload: &Payload<'_>,
        range: Option<&PayloadRange>,
    ) -> ErResult<(), SendFrameErr> {
        let secret = payload.is_secret();
        let header = encode(&Frame { message, secret }).er(SendFrameErr::encode)?;
        let header = Payload::from(header.bytes).secret(secret);
        let split = range.map_or(header.len(), PayloadRange::start);

        self.post(&header, payload, split, secret)
            .er_val(SendFrameErr::post)
    }
}
