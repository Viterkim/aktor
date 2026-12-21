use wasm_bindgen::prelude::*;

// An inline_js snippet has its own URL under snippets/. This import goes
// directly into the wasm-bindgen module that exports initSync and default.
#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(thread_local_v2, js_name = "import.meta.url")]
    pub static MODULE_URL: js_sys::JsString;
}

#[wasm_bindgen(inline_js = r#"
const threadWorker = `
URL.revokeObjectURL(import.meta.url);

const scope = self[Symbol.for('aktor.thread')] = { threads: new Set(), groups: new Set() };
let bindings;
let job;
let stopping = false;
let startCalled = false;
let ready = false;
let retired = false;
let destroy;
let stackGate;
let authorize;
const checked = new Promise(resolve => { authorize = resolve; });

// wasm-bindgen waits on its temporary stack when two threads start or finish
// together. Only workers may wait. The audio thread tries once and yields.
function withTempStack(run) {
    while (Atomics.compareExchange(stackGate, 0, 0, 1)) Atomics.wait(stackGate, 0, 1);

    try {
        return run();
    } finally {
        Atomics.store(stackGate, 0, 0);
        Atomics.notify(stackGate, 0);
    }
}

function exception(value) {
    // The panic names its Rust line, the trap's wasm stack under it is just noise.
    if (scope.panic) return { message: scope.panic };

    const message = value?.message || (typeof value === 'string' ? value : null);
    return {
        loading: !ready && !(value instanceof WebAssembly.RuntimeError),
        message: message || 'The worker failed without an error message.',
        stack: value?.stack,
        filename: value?.filename ?? value?.fileName,
        lineno: value?.lineno ?? value?.lineNumber,
        colno: value?.colno ?? value?.columnNumber,
    };
}

async function initialize(data) {
    // An entry can start init() without awaiting it. wasm-bindgen then
    // returns that same promise to us, even after import() has finished.
    const { Instance, instantiate, instantiateStreaming } = WebAssembly;

    function earlyInit() {
        throw new Error('The module tried to start Wasm on its own in a worker.');
    }

    try {
        WebAssembly.Instance = earlyInit;
        if (instantiateStreaming) WebAssembly.instantiateStreaming = earlyInit;

        // wasm-bindgen keeps these exports in its callback closures too.
        WebAssembly.instantiate = async (module, imports) => {
            if (module !== data.module) earlyInit();

            const instance = await instantiate(module, imports);
            const guarded = { ...instance.exports };
            const threadDestroy = guarded.__wbindgen_thread_destroy;

            for (const [name, value] of Object.entries(guarded)) {
                if (typeof value !== 'function') continue;

                guarded[name] = (...args) => {
                    if (retired) throw new Error('browser thread already stopped');
                    if (name !== '__wbindgen_start') return value(...args);

                    startCalled = true;
                    const result = withTempStack(() => value(...args));
                    destroy = threadDestroy;
                    return result;
                };
            }

            Object.defineProperty(instance, 'exports', { value: guarded });
            return { instance, module };
        };

        bindings = await import(data.program);
        if (stopping) return;
        for (const name of ['default', '__aktor_thread_start', '__aktor_thread_cancel']) {
            if (typeof bindings[name] !== 'function') {
                throw new Error('Worker module is missing ' + name + '.');
            }
        }

        const wasm = await bindings.default({ module_or_path: data.module, memory: data.memory });
        if (wasm?.memory !== data.memory || !destroy) {
            throw new Error('Browser thread did not import the shared memory.');
        }

        ready = true;
    } finally {
        WebAssembly.Instance = Instance;
        WebAssembly.instantiate = instantiate;
        if (instantiateStreaming) WebAssembly.instantiateStreaming = instantiateStreaming;
    }
}

async function finish(outcome, orderly = true) {
    if (retired) return;

    if (!orderly) {
        if (!scope.trapped) {
            scope.trapped = true;

            // A panic in on_result skips observedThread. We still have to wait for each worker to exit.
            for (const thread of scope.threads) {
                thread.ended.then(() => {
                    if (scope.threads.delete(thread)) scope.changed();
                });
            }
        }

        scope.changed?.();
    }

    if (scope.closing) {
        if (outcome.error) self.postMessage({ type: 'aktor-thread-outcome', outcome });
        return;
    }
    scope.closing = true;

    // Closing this worker can kill a nested worker while it holds a shared lock.
    if (scope.threads.size || scope.groups.size) {
        if (outcome.error || outcome.failed) {
            self.postMessage({ type: 'aktor-thread-outcome', outcome });
            outcome = {};
        }

        const drained = new Promise(resolve => {
            scope.changed = () => {
                if (!scope.threads.size && !scope.groups.size) return resolve();

                const draining = [...scope.threads].flatMap(thread =>
                    thread.draining.length ? thread.draining : [thread.name]
                );
                self.postMessage({ type: 'aktor-thread-draining', draining });
            };
        });
        scope.changed();
        for (const stop of scope.groups) stop();
        for (const thread of scope.threads) thread.stop();
        await drained;
    }

    // Pending Promise callbacks must never enter Wasm after this last call.
    orderly = !scope.trapped;
    retired = true;

    try {
        if (orderly && destroy) withTempStack(destroy);
        outcome.retired = orderly && (!startCalled || !!destroy);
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
self.onmessageerror = () => {
    finish({ error: { message: 'Could not read the thread start message' } });
};

self.onmessage = async ({ data }) => {
    if (scope.closing) return;

    if (data.checked) {
        authorize(data.error);
        return;
    }

    if (data.cancel) {
        stopping = true;

        if (ready) {
            bindings.__aktor_thread_cancel(job);
        } else {
            finish({ done: true });
        }

        return;
    }

    job = data.job;
    stackGate = data.stackGate;

    // This worker's own location is a blob URL. Use the same base for threads it starts.
    scope.base = data.base;
    scope.program = data.program;

    let outcome = { done: true };
    let orderly = true;

    try {
        // Ownership of handOver changes synchronously, even while the page
        // is checking that the URL isn't its own application entry point.
        const error = await checked;
        if (stopping) return;
        if (error) {
            outcome = { error };
            return;
        }

        await initialize(data);
        if (stopping) return;

        self.postMessage({ type: 'aktor-thread-started' });
        outcome.failed = await bindings.__aktor_thread_start(job, data.handOver);
    } catch (error) {
        orderly = !(error instanceof WebAssembly.RuntimeError);
        outcome = { error: exception(error) };
    } finally {
        finish(outcome, orderly);
    }
};
`;

export function recordPanic(message) {
    const thread = globalThis[Symbol.for('aktor.thread')] ?? globalThis[Symbol.for('aktor.audio')];
    if (thread) thread.panic = message;
}

export function browserProgram(url) {
    return String(globalThis[Symbol.for('aktor.thread')]?.program ?? globalThis.aktorProgram ?? url);
}

function programError(program, error) {
    const reason = error?.message || (typeof error === 'string' ? error : 'The browser gave no details.');
    const end = /[.!?]$/.test(reason) ? '' : '.';
    return {
        message: 'Could not load ' + program + '. ' + reason + end
            + ' For a bundle, serve the whole wasm-bindgen pkg folder including snippets/ '
            + 'and point globalThis.aktorProgram at the JS bindings in that folder.',
        stack: error?.stack, filename: error?.filename ?? error?.fileName ?? program,
        lineno: error?.lineno ?? error?.lineNumber, colno: error?.colno ?? error?.columnNumber,
    };
}

function workerFile(program, { filename, stack }) {
    if (typeof filename === 'string' && filename && filename !== program && !filename.startsWith('blob:')) {
        return filename;
    }

    if (typeof stack !== 'string') return;

    // Chrome only gives us the file in the stack. The blob URL belongs to our worker script.
    for (const [, file] of stack.matchAll(/(?:^|[\s(@])(\w+:\/\/\S+?):\d+(?::\d+)?\)?$/gm)) {
        if (file !== program) return file;
    }
}

function workerError(program, error) {
    const file = workerFile(program, error);
    return {
        ...error,
        message: 'Could not load ' + program + ' in the worker. ' + error.message
            + (file ? ' (' + file + ')' : '')
            + '\nEvery worker loads every wasm-bindgen snippet. Check for window or document at the top level. '
            + 'https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md#build',
    };
}

function programUrl(program, base) {
    try {
        return new URL(program, base).href;
    } catch (error) {
        throw programError(program, error);
    }
}

async function checkProgram(program, required, ended) {
    let timer;
    try {
        // The template string looks pointless. With a plain variable Vite's dev server
        // adds its page client to this file, and that dies in the AudioWorklet.
        const loading = import(/* webpackIgnore: true */ /* @vite-ignore */ `${program}`);
        const pending = [loading];
        if (ended) pending.push(ended);

        // Only the page's own module can be awaiting this thread at the
        // top level. An explicit URL may still need its first download.
        if (globalThis.aktorProgram == null) {
            pending.push(new Promise((_, reject) => {
                // One 5 second timeout also fires right after a closed laptop wakes up.
                // However long the page stood still, it only costs us one tick here.
                let ticks = 0;
                timer = setInterval(() => {
                    ticks += 1;
                    if (ticks === 50) reject(new Error(
                        'Still waiting for the module to load. Is the app awaiting startup at the top level?'
                    ));
                }, 100);
            }));
        }

        const bindings = await Promise.race(pending);
        if (!bindings) return;

        for (const name of required) {
            if (typeof bindings[name] !== 'function') {
                throw new Error('Missing export ' + name + '. This may be the bundled app entry point.');
            }
        }
        return program;
    } catch (error) {
        throw programError(program, error);
    } finally {
        clearInterval(timer);
    }
}

export async function audioProgram(program) {
    return checkProgram(programUrl(program, location.href), [
        'initSync', '__aktor_audio_start', '__aktor_audio_process', '__aktor_audio_stop', '__aktor_audio_close',
    ]);
}

export function openThread(name, program, module, memory, stackAddress, job, handOver) {
    // WebKitGTK can share memory without having a SharedArrayBuffer global.
    const allowed = globalThis.crossOriginIsolated || typeof SharedArrayBuffer !== 'undefined';
    if (!allowed || memory.buffer.constructor.name !== 'SharedArrayBuffer') {
        throw new Error('Browser threads require a shared-memory Wasm build and cross-origin isolation');
    }

    const parent = globalThis[Symbol.for('aktor.thread')];
    if (parent?.closing) throw new Error('Cannot start a thread while its parent is closing');

    const base = parent?.base ?? globalThis.location.href;
    program = programUrl(program, base);
    const url = URL.createObjectURL(new Blob([threadWorker], { type: 'text/javascript' }));
    let worker;

    // WebKit can still be fetching the blob after new Worker returns.
    try {
        worker = new Worker(url, { type: 'module', name });
    } catch (error) {
        URL.revokeObjectURL(url);
        throw error;
    }

    try {
        const stackGate = new Int32Array(memory.buffer, stackAddress, 1);
        worker.postMessage({ program, base, module, memory, stackGate, job, handOver }, handOver);
    } catch (error) {
        // The worker never received our memory, so it can't hold a shared lock.
        worker.terminate();
        URL.revokeObjectURL(url);
        throw error;
    }

    const thread = { worker, name, retired: false, draining: [] };
    thread.ended = new Promise(resolve => { thread.end = resolve; });
    thread.closed = new Promise(resolve => { thread.close = resolve; });
    thread.finished = new Promise((resolve, reject) => {
        let published = false;
        let started = false;

        // A nested worker inherits the program the page already checked.
        const checked = parent ? Promise.resolve() : checkProgram(program, [
            'default', '__aktor_thread_start', '__aktor_thread_cancel',
        ], thread.ended);
        checked.then(
            () => { if (!published) worker.postMessage({ checked: true }); },
            error => {
                if (!published) worker.postMessage({ checked: true, error });
            },
        );

        function lateError(error, destruction = false) {
            if (thread.onError) thread.onError(error, destruction);
            else lateThreadError(thread, error);
        }

        function publish(outcome) {
            const error = outcome.error?.loading ? workerError(program, outcome.error) : outcome.error;

            if (published) {
                if (error) lateError(error);
                return;
            }

            published = true;
            if (outcome.done) resolve();
            else reject(error);
        }

        function end() {
            worker.onmessage = null;
            worker.onerror = null;
            thread.onError = null;
            thread.worker = null;
            thread.end();
        }

        worker.onerror = event => {
            event.preventDefault();
            if (!started) URL.revokeObjectURL(url);

            const message = event.message || event.error?.message || (started
                ? 'The browser reported a worker error without details.'
                : 'The browser could not start the worker. Check whether worker-src allows blob: URLs.');
            const error = {
                message, stack: event.error?.stack,
                filename: event.filename || program, lineno: event.lineno, colno: event.colno
            };

            if (thread.onError) {
                if (thread.onError(error, false)) return;
            } else if (!thread.stop()) {
                // Once the body has started, an error event doesn't mean it has exited.
                publish({ error });
                return;
            }

            if (!started) worker.postMessage({ cancel: true });
            publish({ error });
            end();
        };
        worker.onmessage = ({ data }) => {
            if (data?.type === 'aktor-thread-started') {
                started = true;
                return;
            }
            if (data?.type === 'aktor-thread-draining') {
                thread.draining = data.draining;
                parent?.changed?.();
                return;
            }
            if (data?.type === 'aktor-thread-outcome') {
                publish(data.outcome);
                return;
            }
            if (data?.type !== 'aktor-thread-finished') return;

            const { outcome } = data;
            thread.retired = outcome.retired === true;
            thread.draining = [];
            if (thread.taken && outcome.destruction) {
                lateError(outcome.destruction, true);
            } else {
                thread.destruction = outcome.destruction;
            }
            publish(outcome);

            end();
        };
    });

    return thread;
}

export function superviseThread(thread, stop) {
    thread.stop = stop;
    globalThis[Symbol.for('aktor.thread')]?.threads.add(thread);
}

export function observedThread(thread) {
    thread.stop = null;
    const parent = globalThis[Symbol.for('aktor.thread')];
    if (!parent) return;

    parent.threads.delete(thread);
    parent.changed?.();
}

export function registerGroup(stop) {
    const parent = globalThis[Symbol.for('aktor.thread')];
    if (!parent) return;

    parent.groups.add(stop);
    if (parent.closing) stop();
}

export function enterGroup(stop) {
    globalThis[Symbol.for('aktor.thread')]?.groups.delete(stop);
}

export function leaveGroup(stop) {
    globalThis[Symbol.for('aktor.thread')]?.groups.add(stop);
}

export function groupClosed() {
    globalThis[Symbol.for('aktor.thread')]?.changed?.();
}

export function onThreadError(thread, onError) { thread.onError = onError; }

export function lateThreadError(thread, error) { console.error(thread.name, error); }

export function takeThreadOutcome(thread) {
    thread.taken = true;

    thread.close(thread.ended);
    return thread.destruction;
}

export function threadRetired(thread) {
    return thread.retired;
}

export function finishThread(thread) {
    return thread.finished;
}

export function endedThread(thread) { return thread.ended; }

export function closedThread(thread) { return thread.closed; }

export function threadDraining(thread) { return thread.draining; }

export function cancelThread(thread) {
    // Let Rust drop its work on its own thread. terminate() can strand shared locks.
    thread.worker?.postMessage({ cancel: true });
}
"#)]
extern "C" {
    pub type Thread;

    #[wasm_bindgen(js_name = recordPanic)]
    pub fn record_panic(message: &str);

    #[wasm_bindgen(js_name = browserProgram)]
    pub fn program(url: &js_sys::JsString) -> String;

    #[wasm_bindgen(js_name = audioProgram)]
    pub fn audio_program(program: &str) -> js_sys::Promise;

    #[wasm_bindgen(catch, js_name = openThread)]
    pub fn open(
        name: &str,
        program: &str,
        module: JsValue,
        memory: JsValue,
        stack_address: u32,
        job: u32,
        hand_over: js_sys::Array,
    ) -> Result<Thread, JsValue>;

    #[wasm_bindgen(js_name = superviseThread)]
    pub fn supervise(thread: &Thread, stop: &Closure<dyn Fn() -> bool>);

    #[wasm_bindgen(js_name = observedThread)]
    pub fn observed(thread: &Thread);

    #[wasm_bindgen(js_name = registerGroup)]
    pub fn register_group(stop: &Closure<dyn Fn()>);

    #[wasm_bindgen(js_name = enterGroup)]
    pub fn enter_group(stop: &Closure<dyn Fn()>);

    #[wasm_bindgen(js_name = leaveGroup)]
    pub fn leave_group(stop: &Closure<dyn Fn()>);

    #[wasm_bindgen(js_name = groupClosed)]
    pub fn group_closed();

    #[wasm_bindgen(js_name = onThreadError)]
    pub fn on_error(thread: &Thread, callback: &Closure<dyn FnMut(JsValue, bool) -> bool>);

    #[wasm_bindgen(js_name = lateThreadError)]
    pub fn late_error(thread: &Thread, report: &str);

    #[wasm_bindgen(js_name = takeThreadOutcome)]
    pub fn take_outcome(thread: &Thread) -> JsValue;

    #[wasm_bindgen(js_name = threadRetired)]
    pub fn retired(thread: &Thread) -> bool;

    #[wasm_bindgen(js_name = finishThread)]
    pub fn finished(thread: &Thread) -> js_sys::Promise;

    #[wasm_bindgen(js_name = endedThread)]
    pub fn ended(thread: &Thread) -> js_sys::Promise;

    #[wasm_bindgen(js_name = closedThread)]
    pub fn closed(thread: &Thread) -> js_sys::Promise;

    #[wasm_bindgen(js_name = threadDraining)]
    pub fn draining(thread: &Thread) -> js_sys::Array;

    #[wasm_bindgen(js_name = cancelThread)]
    pub fn cancel(thread: &Thread);
}
