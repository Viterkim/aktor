use wasm_bindgen::prelude::*;

// In inline_js, import.meta.url points to the snippet. We need the wasm-bindgen module.
#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(thread_local_v2, js_name = "import.meta.url")]
    pub static MODULE_URL: js_sys::JsString;
}

#[wasm_bindgen(inline_js = r#"
const threadWorker = `
URL.revokeObjectURL(import.meta.url);

const scope = self[Symbol.for('aktor.thread')] = { pendingTickets: new Map() };
let bindings;
let unwinds;
let ready = false;
let retired = false;
let destroy;
let stackGate;
let authorize;
let rawExports;
let stackBroken = false;
const checked = new Promise(resolve => { authorize = resolve; });

// self.close() would stop the worker before it could report completion or a crash to the page.
const close = self.close.bind(self);
self.close = () => { throw new Error('Cannot call self.close() on a browser thread. Return from the thread function to finish the job.'); };

// A worker blocked in Atomics.wait can't run pending wasm-bindgen tasks.
const pending = new Set();
let signalProgress;
scope.trackPending = promise => {
    pending.add(promise);
    promise.then(() => {
        pending.delete(promise);
        signalProgress?.();
    });
};
const { waitAsync } = Atomics;
if (waitAsync) Atomics.waitAsync = (...args) => {
    const wait = waitAsync.apply(Atomics, args);
    if (wait.async) scope.trackPending(wait.value);
    return wait;
};

const turns = new MessageChannel();
function turn() {
    return new Promise(resolve => {
        turns.port1.onmessage = resolve;
        turns.port2.postMessage(null);
    });
}

// wasm-bindgen shares a temporary stack across threads. The audio thread can't wait for it.
function withTempStack(run) {
    for (;;) {
        const state = Atomics.compareExchange(stackGate, 0, 0, 1);
        if (!state) break;
        if (state === 2) {
            stackBroken = true;
            throw new Error('A browser thread failed during startup, usually because Wasm ran out of memory. Reload the page before starting another thread.');
        }
        Atomics.wait(stackGate, 0, 1);
    }

    // After a trap wasm-bindgen's stack remains locked. State 2 prevents the next worker from waiting forever.
    let releaseState = 2;
    try {
        const result = run();
        releaseState = 0;
        return result;
    } finally {
        Atomics.store(stackGate, 0, releaseState);
        Atomics.notify(stackGate, 0);
    }
}

// Browsers can report a stack overflow as plain text or a WebAssembly.RuntimeError.
function isTrap(error) {
    return error instanceof WebAssembly.RuntimeError
        || /^(Uncaught )?RuntimeError|Maximum call stack|too much recursion/.test(error?.message ?? error);
}

function exception(value) {
    value = scope.overflow ?? value;

    // The Rust panic already has the source location. The trap just adds a Wasm stack.
    const panicked = scope.panicOf?.(value, rawExports?.__aktor_thread_panicking());
    if (panicked) return panicked;

    const message = value?.message || (typeof value === 'string' ? value : null);
    return {
        loading: !ready && !stackBroken && !(value instanceof WebAssembly.RuntimeError),
        message: message || 'The worker failed without an error message.',
        stack: value?.stack,
        filename: value?.filename ?? value?.fileName,
        lineno: value?.lineno ?? value?.lineNumber,
        colno: value?.colno ?? value?.columnNumber,
    };
}

async function initialize(data) {
    // The app entry point can call init() without awaiting it. wasm-bindgen reuses that promise.
    const { Instance, instantiate, instantiateStreaming } = WebAssembly;

    function earlyInit() {
        throw new Error('The module tried to start Wasm before Aktor initialized the worker.');
    }

    try {
        WebAssembly.Instance = earlyInit;
        if (instantiateStreaming) WebAssembly.instantiateStreaming = earlyInit;

        // wasm-bindgen captures the exports in callback closures.
        WebAssembly.instantiate = async (module, imports) => {
            if (module !== data.module) earlyInit();

            const instance = await instantiate(module, imports);
            const guarded = { ...instance.exports };
            const threadDestroy = guarded.__wbindgen_thread_destroy;
            rawExports = instance.exports;

            // A trap on this worker shouldn't set the shared termination flag.
            if (guarded.__instance_terminated) guarded.__instance_terminated = { value: NaN };

            for (const [name, value] of Object.entries(guarded)) {
                if (typeof value !== 'function') continue;

                guarded[name] = (...args) => {
                    if (retired) throw new Error('browser thread already stopped');
                    if (name !== '__wbindgen_start') return value(...args);

                    const result = withTempStack(() => value(...args));
                    destroy = threadDestroy;
                    return result;
                };
            }

            Object.defineProperty(instance, 'exports', { value: guarded });
            return { instance, module };
        };

        bindings = await import(data.program);
        for (const name of ['default', '__aktor_thread_run']) {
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

async function work(id) {
    do {
        await bindings.__aktor_thread_run(id);

        // Spawned tasks may need this worker's event loop.
        await turn();
        if (pending.size) {
            bindings.__aktor_thread_withdraw(id);
            while (pending.size) {
                // Promise.race adds another callback to each pending promise on every pass.
                await new Promise(resolve => { signalProgress = resolve; });
                await turn();
                // Wait a second turn because the browser reports traps after the first.
                await turn();
            }
            bindings.__aktor_thread_rest(id);
        }
    } while (bindings.__aktor_thread_next(id));
}

function retire() {
    let error;

    // Pending callbacks must never enter Wasm with a freed stack.
    retired = true;
    try {
        if (destroy) withTempStack(destroy);
    } catch (thrown) {
        error = exception(thrown);
    }

    self.postMessage({ type: 'aktor-left', error });
    close();
}

function reportCrash(error) {
    if (retired) return;
    retired = true;
    // A thread spinning on this worker's lock can only see the shared counter.
    if (stackGate) Atomics.add(stackGate, 1, 1);

    try {
        self.postMessage({ type: 'aktor-died', error, ready });
    } catch {
        // The thrown object might not support structured cloning.
        self.postMessage({ type: 'aktor-died', error: { message: String(error.message) }, ready });
    }
    close();
}

// Without unwinding the worker can't run destructors.
function resumeAfterError(error) {
    if (error?.name === 'PanicError') {
        console.error('Aktor: a task or callback panicked on a browser thread\\n' + exception(error).message);
    } else if (ready && unwinds && !isTrap(error)) {
        console.error('Aktor: uncaught exception or rejected promise on a browser thread', error);
    } else {
        return false;
    }

    rawExports.__aktor_thread_nudge();
    return true;
}

self.addEventListener('error', event => {
    event.preventDefault();
    if (resumeAfterError(event.error ?? event.message)) return;
    reportCrash({
        ...exception(event.error ?? event.message),
        filename: event.filename,
        lineno: event.lineno,
        colno: event.colno,
    });
});
self.addEventListener('unhandledrejection', event => {
    event.preventDefault();
    if (resumeAfterError(event.reason)) return;
    reportCrash(exception(event.reason));
});
self.onmessage = async ({ data }) => {
    if (data.checked) {
        authorize(data.error);
        return;
    }
    if (data.ticket !== undefined) {
        scope.pendingTickets.get(data.ticket)?.(data.port);
        scope.pendingTickets.delete(data.ticket);
        return;
    }

    stackGate = data.stackGate;
    unwinds = data.unwinds;
    scope.id = data.id;

    try {
        const error = await checked;
        if (error) {
            reportCrash(error);
            return;
        }

        await initialize(data);
        self.postMessage({ type: 'aktor-ready' });
        await work(data.id);
        retire();
    } catch (error) {
        reportCrash(exception(error));
    }
};
`;

let caught;

export function recordPanic(message, file, line, column, task) {
    const thread = globalThis[Symbol.for('aktor.thread')] ?? globalThis[Symbol.for('aktor.audio')] ?? caught;
    if (!thread) return;

    thread.panics = [...(thread.panics ?? []).slice(-7), { message, place: { file, line, column }, task, at: Date.now() }];
    thread.panicOf = panicOf;
}

function panicOf(error, dying) {
    const last = this.panics?.at(-1);
    if (!last) return;

    if (error?.name === 'PanicError') {
        const suffix = error.message === 'No panic message available' ? ' without a message' : ': ' + error.message;
        const matches = this.panics.filter(({ message, place }) =>
            message === 'panicked at ' + place.file + ':' + place.line + ':' + place.column + suffix);

        // The same message from two locations is ambiguous.
        if (matches.length && matches.every(panic => panic.message === matches[0].message)) {
            return { ...matches.at(-1), panicked: true };
        }
        return { message: 'panicked' + suffix, panicked: true };
    }
    if (!dying) return;

    // A panic in Drop during unwinding aborts the thread. std omits the original panic.
    const recent = this.panics.filter(panic => panic.task === last.task && last.at - panic.at < 50).slice(-3);
    return {
        message: recent.map(panic => panic.message).join('\n'),
        place: recent.length === 1 ? last.place : undefined,
        task: last.task,
        panicked: true,
    };
}

export function catchThrown(run) {
    const outer = caught;
    // Keep panic locations for catchTrap if a trap escapes.
    const context = caught = outer ?? {};

    try {
        run();
    } catch (error) {
        if (error instanceof WebAssembly.RuntimeError) throw error;

        const thread = globalThis[Symbol.for('aktor.thread')] ?? globalThis[Symbol.for('aktor.audio')] ?? context;
        if (/^(Maximum call stack|too much recursion)/.test(error?.message)) {
            // Rethrowing makes Firefox run destructors. Return nothing so Rust traps.
            thread.overflow = error;
            return;
        }

        const panicked = error?.name === 'PanicError' && thread.panicOf?.(error);
        return panicked || (typeof error === 'object' && error ? error : { message: String(error) });
    } finally {
        caught = outer;
    }
}

export function catchTrap(run, exports, memory) {
    const outer = caught;
    const context = caught = {};

    try {
        run();
    } catch (error) {
        // Clear the shared termination flag or wasm-bindgen stops the whole program.
        const flag = exports.__instance_terminated;
        if (flag) new Int32Array(memory.buffer, flag.value, 1)[0] = 0;

        const dying = !flag || error instanceof WebAssembly.RuntimeError;
        const { stack } = context.overflow ?? error ?? {};
        return context.panicOf?.(error, dying) ?? { message: stack ?? String(error) };
    } finally {
        caught = outer;
    }
}

export function browserProgram(url) {
    return String(globalThis.aktorProgram ?? url);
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

    // In Chrome the file is only in the stack. The blob URL is our worker script.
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

async function checkProgram(program, required) {
    let timer;
    try {
        // Without the template string Vite injects its page client and breaks the AudioWorklet.
        const loading = import(/* webpackIgnore: true */ /* @vite-ignore */ `${program}`);
        const pending = [loading];

        // Only the page's own module can be waiting for this thread at the top level.
        // An explicit URL might need its first download.
        if (globalThis.aktorProgram == null) {
            pending.push(new Promise((_, reject) => {
                // Count system sleep as one tick. A single timeout would fire as soon as the system wakes.
                let ticks = 0;
                timer = setInterval(() => {
                    ticks += 1;
                    if (ticks === 50) reject(new Error(
                        'Module load timed out. Check for a top level await that depends on thread startup.'
                    ));
                }, 100);
            }));
        }

        const bindings = await Promise.race(pending);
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

const workers = new Map();

const tickets = new Map();
// The page may receive a request for a ticket before another worker sends the object.
const pickups = new Map();
const swept = new Set();

function keepTicket(id, port, staysOn) {
    const pickup = pickups.get(id);
    pickups.delete(id);

    if (pickup) pickup.resolve(port);
    else tickets.set(id, { port, staysOn });
}

function pickUp(id, maker, resolve) {
    const port = tickets.get(id)?.port;
    tickets.delete(id);

    if (port || swept.delete(id) || !workers.has(maker)) resolve(port);
    else pickups.set(id, { maker, resolve });
}

function unpack(port) {
    return new Promise(resolve => {
        const done = object => {
            port.close();
            resolve(object);
        };
        port.onmessage = ({ data }) => done(data);
        port.onmessageerror = () => done();
    });
}

function stopper(object) {
    return object?.stop ?? object?.close ?? object?.cancel;
}

async function stop(objects = []) {
    await Promise.all(objects.map(async object => {
        try {
            await stopper(object)?.call(object);
        } catch (error) {
            console.error('Aktor: failed to release an object from a dropped ticket', error);
        }
    }));
}

async function releaseTicket(port) {
    if (port) await stop(await unpack(port));
}

function resolveMissingTickets(id) {
    for (const [ticket, { maker, resolve }] of pickups) {
        if (maker !== id) continue;

        pickups.delete(ticket);
        resolve();
    }
}

function nextTurn(run) {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = () => {
        port1.close();
        run();
    };
    port2.postMessage(null);
}

// The page can't tell which tickets a crashed worker held. Give other threads 5 seconds to claim theirs.
export function sweepTickets(before) {
    setTimeout(() => {
        for (const [id, { port, staysOn }] of tickets) {
            if (id >= before || !staysOn) continue;

            tickets.delete(id);
            swept.add(id);
            releaseTicket(port);
        }
    }, 5000);
}

export function putTicket(id, objects) {
    const { port1, port2 } = new MessageChannel();
    const staysOn = objects.some(object => stopper(object) !== undefined);
    // Check all streams first. postMessage can detach earlier objects before failing on a locked stream.
    if (objects.some(object => object?.locked)) throw new TypeError('Cannot transfer a locked stream');
    port1.postMessage(objects, objects);

    if (threadId()) self.postMessage({ type: 'aktor-ticket', ticket: id, port: port2, staysOn }, [port2]);
    else keepTicket(id, port2, staysOn);
}

export function dropTicket(id, maker) {
    if (threadId()) self.postMessage({ type: 'aktor-ticket-drop', ticket: id, maker });
    else pickUp(id, maker, releaseTicket);
}

export function takeTicket(id, maker) {
    const thread = globalThis[Symbol.for('aktor.thread')];
    const pickup = new Promise(resolve => {
        if (thread) {
            thread.pendingTickets.set(id, resolve);
            self.postMessage({ type: 'aktor-ticket-take', ticket: id, maker });
        } else {
            pickUp(id, maker, resolve);
        }
    });

    const take = { cancelled: false, objects: undefined };
    take.object = pickup.then(async port => {
        if (port) take.objects = await unpack(port);
        if (take.cancelled) await stop(take.objects);
        return take.objects;
    });

    // Keep the worker awake to cancel any stream the page delivers after cancellation.
    thread?.trackPending(take.object);
    return take;
}

export function leaveTicket(take) {
    take.cancelled = true;
    stop(take.objects);
}

export function needsSharedMemory(what, memory, flags) {
    if (memory.buffer.constructor.name !== 'SharedArrayBuffer') {
        throw new Error(what + ' require shared Wasm memory. Rebuild this module with ' + flags);
    }
}

export function needsIsolation(what) {
    // WebKitGTK can share memory without having a SharedArrayBuffer global.
    if (!globalThis.crossOriginIsolated && typeof SharedArrayBuffer === 'undefined') {
        throw new Error(what + ' need a page with the headers Cross-Origin-Opener-Policy: same-origin '
            + 'and Cross-Origin-Embedder-Policy: require-corp');
    }
}

export function openThread(id, name, program, module, memory, stackAddress, unwinds, flags, onJob, onCrash) {
    needsSharedMemory('Browser threads', memory, flags);
    needsIsolation('Browser threads');

    program = programUrl(program, globalThis.location.href);
    const url = URL.createObjectURL(new Blob([threadWorker], { type: 'text/javascript' }));
    let worker;

    // WebKit may fetch the blob later. Let the worker revoke its URL.
    try {
        worker = new Worker(url, { type: 'module', name });
    } catch (error) {
        URL.revokeObjectURL(url);
        throw error;
    }

    try {
        const stackGate = new Int32Array(memory.buffer, stackAddress, 2);
        worker.postMessage({ id, program, module, memory, stackGate, unwinds });
    } catch (error) {
        // The worker never received our memory, so it can't hold a shared lock.
        worker.terminate();
        URL.revokeObjectURL(url);
        throw error;
    }

    workers.set(id, worker);
    checkProgram(program, ['default', '__aktor_thread_run']).then(
        () => worker.postMessage({ checked: true }),
        error => worker.postMessage({ checked: true, error }),
    );

    // A slow download and a stuck import look the same, so only warn.
    const slow = setTimeout(() => {
        console.warn('Aktor: ' + JSON.stringify(name) + ' has been loading ' + program + ' for 10 seconds. '
            + 'The download may be slow, or a worker snippet may be waiting for a page event like DOMContentLoaded.');
    }, 10000);

    function unregister() {
        clearTimeout(slow);
        worker.onmessage = null;
        worker.onerror = null;
        workers.delete(id);
        resolveMissingTickets(id);
    }

    worker.onerror = event => {
        event.preventDefault();
        URL.revokeObjectURL(url);
        unregister();
        onCrash(id, {
            message: event.message || event.error?.message
                || 'The browser could not start the worker. Check whether worker-src allows blob: URLs.',
            stack: event.error?.stack,
            filename: event.filename || program, lineno: event.lineno, colno: event.colno,
        }, false);
    };
    worker.onmessage = ({ data }) => {
        switch (data?.type) {
            case 'aktor-ready':
                clearTimeout(slow);
                break;
            case 'aktor-open':
                onJob(data.job);
                break;
            case 'aktor-ticket':
                keepTicket(data.ticket, data.port, data.staysOn);
                break;
            case 'aktor-ticket-take':
                // Wait one turn for crash reports to avoid keeping the port open on a crashed worker.
                nextTurn(() => pickUp(data.ticket, data.maker, port => {
                    if (workers.has(id)) worker.postMessage({ ticket: data.ticket, port }, port ? [port] : []);
                    else releaseTicket(port);
                }));
                break;
            case 'aktor-ticket-drop':
                pickUp(data.ticket, data.maker, releaseTicket);
                break;
            case 'aktor-died':
                unregister();
                onCrash(id, data.error?.loading ? workerError(program, data.error) : data.error, data.ready);
                break;
            case 'aktor-left':
                unregister();
                if (data.error) console.error(name, data.error);
                break;
        }
    };
}

export function parallelism() { return globalThis.navigator?.hardwareConcurrency || 2; }

export function threadId() { return globalThis[Symbol.for('aktor.thread')]?.id ?? 0; }

// postMessage works even if the requesting worker never returns to its event loop.
export function askPage(job) {
    self.postMessage({ type: 'aktor-open', job });
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = recordPanic)]
    pub fn record_panic(
        message: &str,
        file: Option<&str>,
        line: Option<u32>,
        column: Option<u32>,
        task: Option<u32>,
    );

    #[wasm_bindgen(js_name = catchTrap)]
    pub fn catch_trap(
        run: &mut dyn FnMut(),
        exports: JsValue,
        memory: JsValue,
    ) -> Option<js_sys::Object>;

    #[cfg(panic = "unwind")]
    #[wasm_bindgen(js_name = catchThrown)]
    pub fn catch_thrown(run: &mut dyn FnMut()) -> Option<js_sys::Object>;

    #[wasm_bindgen(js_name = browserProgram)]
    pub fn program(url: &js_sys::JsString) -> String;

    #[wasm_bindgen(js_name = audioProgram)]
    pub fn audio_program(program: &str) -> js_sys::Promise;

    pub fn parallelism() -> usize;

    #[wasm_bindgen(js_name = threadId)]
    pub fn thread() -> u32;

    #[wasm_bindgen(catch, js_name = openThread)]
    pub fn open(
        id: u32,
        name: &str,
        program: &str,
        module: JsValue,
        memory: JsValue,
        stack_address: u32,
        unwinds: bool,
        flags: &str,
        on_job: &Closure<dyn Fn(u32)>,
        on_crash: &Closure<dyn Fn(u32, JsValue, bool)>,
    ) -> Result<(), JsValue>;

    #[wasm_bindgen(js_name = askPage)]
    pub fn request_job(job: u32);

    #[wasm_bindgen(catch, js_name = needsSharedMemory)]
    pub fn needs_shared_memory(what: &str, memory: &JsValue, flags: &str) -> Result<(), JsValue>;

    #[wasm_bindgen(catch, js_name = needsIsolation)]
    pub fn needs_isolation(what: &str) -> Result<(), JsValue>;

    pub type Take;
    #[wasm_bindgen(method, getter)]
    pub fn object(this: &Take) -> js_sys::Promise;

    #[wasm_bindgen(catch, js_name = putTicket)]
    pub fn put_ticket(id: u32, objects: &js_sys::Array) -> Result<(), JsValue>;

    #[wasm_bindgen(js_name = takeTicket)]
    pub fn take_ticket(id: u32, maker: u32) -> Take;

    #[wasm_bindgen(js_name = leaveTicket)]
    pub fn leave_ticket(take: &Take);

    #[wasm_bindgen(js_name = dropTicket)]
    pub fn drop_ticket(id: u32, maker: u32);

    #[wasm_bindgen(js_name = sweepTickets)]
    pub fn sweep_tickets(before: u32);
}
