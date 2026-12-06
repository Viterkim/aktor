use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = r#"
const actorWorker = `
let bindings;
let exports;
let job;
let stopping = false;
let initializing = false;
let retired = false;
let destroy;

function exception(value) {
    return { message: String(value?.message ?? value), stack: value?.stack };
}

function finish(outcome, orderly = true) {
    if (retired) return;

    // Pending Promise callbacks must never enter Wasm after this last call.
    retired = true;

    try {
        if (orderly && destroy) destroy();
        outcome.retired = orderly && (!initializing || !!destroy);
    } catch (error) {
        outcome.destruction = exception(error);
    }

    self.postMessage({ type: 'aktor-thread-finished', outcome });
    self.close();
}

self.addEventListener('error', event => {
    event.preventDefault();
    finish({ error: { ...exception(event.error ?? event.message), filename: event.filename, lineno: event.lineno, colno: event.colno } }, false);
});
self.addEventListener('unhandledrejection', event => {
    event.preventDefault();
    finish({ error: exception(event.reason) }, false);
});

self.onmessage = async ({ data }) => {
    // A cancel is what the page asked for, so it ends clean. Still importing, finish's
    // self.close() ends the worker and the import with it. That import's failure isn't observed,
    // the page asked it to stop so it's moot. Mid Wasm setup it finishes that first so destroy
    // can run.
    if (data.cancel) {
        stopping = true;

        if (exports) {
            bindings.__aktor_thread_cancel(job);
        } else if (!initializing) {
            finish({ done: true });
        }

        return;
    }

    job = data.job;

    let outcome = { done: true };
    let orderly = true;

    try {
        bindings = await import(data.program);

        // The page cancelled the start, stopping here is what it asked for.
        if (stopping) return;
        initializing = true;
        const instantiate = WebAssembly.instantiate;
        let threadDestroy;

        // wasm-bindgen keeps these exports in its callback closures too.
        WebAssembly.instantiate = async (module, imports) => {
            const instance = await instantiate(module, imports);
            if (module !== data.module) return instance;

            const guarded = { ...instance.exports };
            threadDestroy = guarded.__wbindgen_thread_destroy;

            for (const [name, value] of Object.entries(guarded)) {
                if (typeof value !== 'function') continue;

                guarded[name] = (...args) => {
                    if (retired) throw new Error('actor worker already stopped');
                    return value(...args);
                };
            }

            Object.defineProperty(instance, 'exports', { value: guarded });
            return { instance, module };
        };

        try {
            exports = await bindings.default({ module_or_path: data.module, memory: data.memory });
        } finally {
            WebAssembly.instantiate = instantiate;
        }

        if (exports.memory !== data.memory || !threadDestroy) {
            throw new Error('actor worker did not import the shared memory');
        }

        destroy = threadDestroy;
        if (stopping) return;

        await bindings.__aktor_thread_start(job);
    } catch (error) {
        orderly = !(error instanceof WebAssembly.RuntimeError);
        outcome = { error: exception(error) };
    } finally {
        finish(outcome, orderly);
    }
};
`;

export function openThread(program, module, memory, job, onError) {
    if (!(memory.buffer instanceof SharedArrayBuffer)) {
        throw new Error('BrowserThread requires a shared-memory Wasm build and cross-origin isolation');
    }

    program = new URL(program, globalThis.location.href).href;
    const url = URL.createObjectURL(new Blob([actorWorker], { type: 'text/javascript' }));
    let worker;

    try {
        worker = new Worker(url, { type: 'module' });
    } finally {
        URL.revokeObjectURL(url);
    }

    const thread = { worker, job, retired: false };

    // An error the worker didn't handle itself goes to Rust each time. It doesn't stop the
    // worker, so it isn't an end.
    worker.onerror = event => {
        event.preventDefault();
        onError({
            message: event.message, stack: event.error?.stack,
            filename: event.filename || program, lineno: event.lineno, colno: event.colno
        });
    };

    // Only the worker's own last message says it stopped, it comes after its last Wasm call.
    // Rust lets go of onError after this, so nothing calls it anymore.
    const finished = new Promise((resolve, reject) => {
        worker.onmessage = ({ data }) => {
            if (data?.type !== 'aktor-thread-finished') return;

            worker.onerror = null;
            const { outcome } = data;
            thread.retired = outcome.retired === true;
            thread.destruction = outcome.destruction;
            if (outcome.done) resolve();
            else reject(outcome.error);
        };
    });

    try {
        worker.postMessage({ program, module, memory, job });
    } catch (error) {
        worker.terminate();
        throw error;
    }
    thread.finished = finished;
    return thread;
}

export function destructionError(thread) { return thread.destruction; }

export function threadRetired(thread) {
    return thread.retired;
}

export function finishThread(thread) {
    return thread.finished;
}

export function cancelThread(thread) {
    // Let Rust drop its work on its own thread. terminate() can strand shared locks.
    thread.worker.postMessage({ cancel: true });
}
"#)]
extern "C" {
    pub type Thread;

    #[wasm_bindgen(catch, js_name = openThread)]
    pub fn open(
        program: &str,
        module: JsValue,
        memory: JsValue,
        job: u32,
        on_error: &Closure<dyn FnMut(JsValue)>,
    ) -> Result<Thread, JsValue>;

    #[wasm_bindgen(js_name = destructionError)]
    pub fn destruction(thread: &Thread) -> JsValue;

    #[wasm_bindgen(js_name = threadRetired)]
    pub fn retired(thread: &Thread) -> bool;

    #[wasm_bindgen(js_name = finishThread)]
    pub fn finished(thread: &Thread) -> js_sys::Promise;

    #[wasm_bindgen(js_name = cancelThread)]
    pub fn cancel(thread: &Thread);
}

impl Thread {
    /// `on_error` gets every error the page sees on the worker and has to outlive `wait`.
    pub fn start(
        program: &str,
        job: u32,
        on_error: &Closure<dyn FnMut(JsValue)>,
    ) -> Result<Self, JsValue> {
        open(
            program,
            wasm_bindgen::module(),
            wasm_bindgen::memory(),
            job,
            on_error,
        )
    }

    /// Ends on the worker's own last message, nothing of it runs after that.
    pub async fn wait(&self) -> Result<(), JsValue> {
        wasm_bindgen_futures::JsFuture::from(finished(self))
            .await
            .map(|_| ())
    }

    pub fn destruction_error(&self) -> Option<JsValue> {
        let error = destruction(self);
        (!error.is_undefined()).then_some(error)
    }

    pub fn retirement_received(&self) -> bool {
        retired(self)
    }

    pub fn cancel(&self) {
        cancel(self);
    }
}
