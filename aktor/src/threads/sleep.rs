use super::*;
use crate::AktorInstant;
use js_sys::{Atomics, Int32Array, WebAssembly::Memory};
use tokio::sync::Notify;
use wasm_bindgen::{JsCast, memory, throw_val};

// Rebuilding the view after memory.grow would allocate in the audio callback.
// These words are in the initial memory, even for slots created later.
// Sleepers on the same word just recheck their own slots on each wake.
static WORDS: [AtomicI32; 1024] = [const { AtomicI32::new(0) }; 1024];
static NEXT_WORD: AtomicU32 = AtomicU32::new(0);

thread_local! {
    static VIEW: Int32Array = {
        if let Err(error) = runtime::needs_shared_memory("Slots and bells", &memory(), BUILD) {
            throw_val(error);
        }
        let memory = memory().unchecked_into::<Memory>();
        Int32Array::new_with_byte_offset_and_length(
            &memory.buffer(),
            WORDS.as_ptr() as u32,
            WORDS.len() as u32,
        )
    };
}

#[wasm_bindgen(inline_js = r#"
export function waitAsync(words, index, version, wake) {
    const wait = Atomics.waitAsync(words, index, version);
    if (!wait.async) return;

    const pending = { wake };
    wait.value.then(() => pending.wake?.());
    return pending;
}

export function cancelWait(pending) {
    pending.wake = null;
}
"#)]
extern "C" {
    type Pending;

    #[wasm_bindgen(js_name = waitAsync)]
    fn wait_async(
        words: &Int32Array,
        index: u32,
        version: i32,
        wake: &Closure<dyn FnMut()>,
    ) -> Option<Pending>;

    #[wasm_bindgen(js_name = cancelWait)]
    fn cancel_wait(pending: &Pending);
}

pub struct Armed<'a> {
    sleeper: &'a Sleeper,
    version: i32,
    pending: Option<Pending>,
}

impl Default for Sleeper {
    fn default() -> Self {
        Self {
            index: NEXT_WORD.fetch_add(1, Ordering::Relaxed) % WORDS.len() as u32,
            armed: AtomicBool::new(false),
        }
    }
}
impl Sleeper {
    pub fn prepare() {
        VIEW.with(|_| ());
    }

    pub fn arm(&self) -> Armed<'_> {
        let version = WORDS[self.index as usize].load(Ordering::Acquire);
        self.armed.swap(true, Ordering::AcqRel);

        Armed {
            sleeper: self,
            version,
            pending: None,
        }
    }

    pub fn notify(&self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            wake(self.index);
        }
    }
}
impl Armed<'_> {
    /// Only for a thread that may block. It can come back early, so look again after it.
    pub fn wait(self, until: Option<AktorInstant>) {
        let index = self.sleeper.index;
        let result = VIEW.with(|words| match until {
            Some(until) => {
                let left = until.saturating_duration_since(AktorInstant::now());
                let millis = left.as_secs_f64() * 1000.0;
                Atomics::wait_with_timeout(words, index, self.version, millis)
            }
            None => Atomics::wait(words, index, self.version),
        });

        if let Err(error) = result {
            throw_val(error);
        }
    }

    pub async fn next(mut self) {
        let ready = Rc::new(Notify::new());
        let signal = ready.clone();
        let wake = Closure::once_assert_unwind_safe(move || signal.notify_one());

        self.pending =
            VIEW.with(|words| wait_async(words, self.sleeper.index, self.version, &wake));
        if self.pending.is_some() {
            ready.notified().await;
            self.pending = None;
        }
    }
}
impl Drop for Armed<'_> {
    fn drop(&mut self) {
        if let Some(pending) = &self.pending {
            // A cancelled wait can resolve after the worker returned its Wasm stack.
            cancel_wait(pending);
            self.sleeper.notify();
        } else {
            self.sleeper.armed.swap(false, Ordering::AcqRel);
        }
    }
}

fn wake(index: u32) {
    WORDS[index as usize].fetch_add(1, Ordering::Release);

    VIEW.with(|words| {
        if let Err(error) = Atomics::notify(words, index) {
            throw_val(error);
        }
    });
}
