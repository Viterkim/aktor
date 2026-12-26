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

const scope = self[Symbol.for('aktor.thread')] = { asked: new Map() };
let bindings;
let unwinds;
let ready = false;
let retired = false;
let destroy;
let stackGate;
let authorize;
let inside;
let startsBroke = false;
const checked = new Promise(resolve => { authorize = resolve; });

// The page never hears of a closed worker, and whoever waits for this thread would wait forever.
const close = self.close.bind(self);
self.close = () => { throw new Error('self.close() on a browser thread. Return from its body instead.'); };

// A task that isn't done waits with Atomics.waitAsync, ours and wasm-bindgen's too.
const waits = new Set();
let oneIsDone;
scope.waitsFor = promise => {
    waits.add(promise);
    promise.then(() => {
        waits.delete(promise);
        oneIsDone?.();
    });
};
const { waitAsync } = Atomics;
if (waitAsync) Atomics.waitAsync = (...args) => {
    const wait = waitAsync.apply(Atomics, args);
    if (wait.async) scope.waitsFor(wait.value);
    return wait;
};

const turns = new MessageChannel();
function turn() {
    return new Promise(resolve => {
        turns.port1.onmessage = resolve;
        turns.port2.postMessage(null);
    });
}

// wasm-bindgen waits on its temporary stack when two threads start or finish
// together. Only workers may wait. The audio thread tries once and yields.
function withTempStack(run) {
    for (;;) {
        const state = Atomics.compareExchange(stackGate, 0, 0, 1);
        if (!state) break;
        if (state === 2) {
            startsBroke = true;
            throw new Error('An earlier browser thread broke while it started, mostly because the memory was full. No new one can start until you reload the page.');
        }
        Atomics.wait(stackGate, 0, 1);
    }

    // When this one breaks it keeps wasm-bindgen's own lock, and everybody after it would wait there forever.
    let after = 2;
    try {
        const result = run();
        after = 0;
        return result;
    } finally {
        Atomics.store(stackGate, 0, after);
        Atomics.notify(stackGate, 0);
    }
}

// wasm-bindgen throws this one when a panic comes out of Rust.
function unwound(error) {
    return error?.name === 'PanicError';
}

// Rust can't go on after these. A stack overflow isn't a RuntimeError, and without the error itself we only have its text.
function broken(error) {
    return error instanceof WebAssembly.RuntimeError
        || /^(Uncaught )?RuntimeError|Maximum call stack|too much recursion/.test(error?.message ?? error);
}

function exception(value) {
    value = scope.overflow ?? value;

    // The panic names its Rust line, the trap's wasm stack under it is just noise.
    const panicked = scope.panicOf?.(value, inside?.__aktor_thread_panicking());
    if (panicked) return panicked;

    const message = value?.message || (typeof value === 'string' ? value : null);
    return {
        loading: !ready && !startsBroke && !(value instanceof WebAssembly.RuntimeError),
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
            inside = instance.exports;

            // On a trap wasm-bindgen sets a flag that stops the whole program, and every thread shares that word.
            // Only this thread is broken, so its flag goes nowhere and die() stops it.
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

        // The body can leave tasks behind. They run on this thread, so the next body goes elsewhere until they're done.
        await turn();
        if (waits.size) {
            bindings.__aktor_thread_withdraw(id);
            while (waits.size) {
                // Promise.race would leave one more callback on every wait that's still open, each time around.
                await new Promise(resolve => { oneIsDone = resolve; });
                await turn();
                // When that one trapped, the browser tells us after the first turn, and asleep we wouldn't hear it.
                await turn();
            }
            bindings.__aktor_thread_rest(id);
        }
    } while (bindings.__aktor_thread_next(id));
}

function leave() {
    let error;

    // Pending Promise callbacks must never enter Wasm after this last call.
    retired = true;
    try {
        if (destroy) withTempStack(destroy);
    } catch (thrown) {
        error = exception(thrown);
    }

    self.postMessage({ type: 'aktor-left', error });
    close();
}

// Its stack is lost and maybe half of what it did, so nothing runs here anymore.
function die(error) {
    if (retired) return;
    retired = true;
    // Whoever spins on a lock this one had never gets to its event loop, so a message alone doesn't reach it.
    if (stackGate) Atomics.add(stackGate, 1, 1);

    try {
        self.postMessage({ type: 'aktor-died', error, ready });
    } catch {
        // Somebody threw an object that can't leave this thread.
        self.postMessage({ type: 'aktor-died', error: { message: String(error.message) }, ready });
    }
    close();
}

// With unwind Rust cleans up behind a panic and behind an exception from JS. So like on the page only
// somebody's own task or callback is over. With abort an exception leaves everything in Rust as it was.
function survived(error) {
    if (unwound(error)) {
        console.error('Aktor: a task or callback panicked on a browser thread\\n' + exception(error).message);
    } else if (ready && unwinds && !broken(error)) {
        console.error('Aktor: nobody caught this on a browser thread', error);
    } else {
        return false;
    }

    inside.__aktor_thread_nudge();
    return true;
}

self.addEventListener('error', event => {
    event.preventDefault();
    if (survived(event.error ?? event.message)) return;
    die({ ...exception(event.error ?? event.message), filename: event.filename, lineno: event.lineno, colno: event.colno });
});
self.addEventListener('unhandledrejection', event => {
    event.preventDefault();
    if (survived(event.reason)) return;
    die(exception(event.reason));
});
self.onmessage = async ({ data }) => {
    if (data.checked) {
        authorize(data.error);
        return;
    }
    if (data.ticket !== undefined) {
        scope.asked.get(data.ticket)?.(data.port);
        scope.asked.delete(data.ticket);
        return;
    }

    stackGate = data.stackGate;
    unwinds = data.unwinds;
    scope.id = data.id;

    try {
        const error = await checked;
        if (error) {
            die(error);
            return;
        }

        await initialize(data);
        self.postMessage({ type: 'aktor-ready' });
        await work(data.id);
        leave();
    } catch (error) {
        die(exception(error));
    }
};
`;

let caught;

export function recordPanic(message, file, line, column) {
    const thread = globalThis[Symbol.for('aktor.thread')] ?? globalThis[Symbol.for('aktor.audio')] ?? caught;
    if (!thread) return;

    thread.panics = [...(thread.panics ?? []).slice(-7), { message, place: { file, line, column }, at: Date.now() }];
    thread.panicOf = panicOf;
}

// What the panic behind this error said. One that got caught long ago has nothing to do with it.
function panicOf(error, dying) {
    const last = this.panics?.at(-1);
    if (!last) return;

    if (error?.name === 'PanicError') {
        const said = error.message === 'No panic message available' ? ' without a message' : ': ' + error.message;
        const same = this.panics.filter(({ message, place }) =>
            message === 'panicked at ' + place.file + ':' + place.line + ':' + place.column + said);
        // With the same words at two lines we can't tell which one it was.
        if (new Set(same.map(panic => panic.message)).size === 1) return { ...same[0], panicked: true };
        return { message: 'panicked' + said, panicked: true };
    }
    if (!dying) return;

    // A destructor that panics while another panic unwinds ends the thread, and std's last words don't say what came before.
    const dead = this.panics.filter(panic => last.at - panic.at < 50).slice(-3);
    return { message: dead.map(panic => panic.message).join('\n'), place: dead.length === 1 ? last.place : undefined, panicked: true };
}

export function catchThrown(run) {
    const outer = caught;
    // A trap goes on to catchTrap, and that one wants the panics too.
    const here = caught = outer ?? {};
    try {
        run();
    } catch (error) {
        if (error instanceof WebAssembly.RuntimeError) throw error;

        const thread = globalThis[Symbol.for('aktor.thread')] ?? globalThis[Symbol.for('aktor.audio')] ?? here;
        if (/^(Maximum call stack|too much recursion)/.test(error?.message)) {
            // Thrown on from here Firefox runs destructors for it. Rust traps when it gets nothing back.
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
    const here = caught = {};
    try {
        run();
    } catch (error) {
        // wasm-bindgen would end the whole program over a trap, and we caught this one.
        const flag = exports.__instance_terminated;
        if (flag) new Int32Array(memory.buffer, flag.value, 1)[0] = 0;

        const dying = !flag || error instanceof WebAssembly.RuntimeError;
        const { stack } = here.overflow ?? error ?? {};
        return here.panicOf?.(error, dying) ?? { message: stack ?? String(error) };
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

async function checkProgram(program, required) {
    let timer;
    try {
        // The template string looks pointless. With a plain variable Vite's dev server
        // adds its page client to this file, and that dies in the AudioWorklet.
        const loading = import(/* webpackIgnore: true */ /* @vite-ignore */ `${program}`);
        const pending = [loading];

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

// What aktor_ticket() left with the page and nobody used yet, each one still packed in its port.
const tickets = new Map();
// Asked for before it got here. Messages from two workers have no order between them.
const early = new Map();
const swept = new Set();

function keepTicket(id, port, staysOn) {
    const ask = early.get(id);
    early.delete(id);

    if (ask) ask.give(port);
    else tickets.set(id, { port, staysOn });
}

function pickUp(id, maker, give) {
    const port = tickets.get(id)?.port;
    tickets.delete(id);

    if (port || swept.delete(id) || !workers.has(maker)) give(port);
    else early.set(id, { maker, give });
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

// A stream or a port stays open until somebody closes it. A canvas has nothing like that.
function stopper(object) {
    return object?.stop ?? object?.close ?? object?.cancel;
}

async function stop(objects = []) {
    await Promise.all(objects.map(async object => {
        try {
            await stopper(object)?.call(object);
        } catch (error) {
            console.error('Aktor: could not stop what a dropped ticket was for', error);
        }
    }));
}

async function letGo(port) {
    if (port) await stop(await unpack(port));
}

function threadGone(id) {
    for (const [ticket, { maker, give }] of early) {
        if (maker !== id) continue;

        early.delete(ticket);
        give();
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

// A ticket on a dead thread's stack looks like any other from here. So whoever still has
// one for something that stays on gets a moment to use it, and then all of those go.
export function sweepTickets(before) {
    setTimeout(() => {
        for (const [id, { port, staysOn }] of tickets) {
            if (id >= before || !staysOn) continue;

            tickets.delete(id);
            swept.add(id);
            letGo(port);
        }
    }, 5000);
}

export function putTicket(id, objects) {
    const { port1, port2 } = new MessageChannel();
    const staysOn = objects.some(object => stopper(object) !== undefined);
    // The browser only finds out when it gets to that one, and the ones before it are gone then.
    if (objects.some(object => object?.locked)) throw new TypeError('Somebody still reads this stream');
    port1.postMessage(objects, objects);

    if (threadId()) self.postMessage({ type: 'aktor-ticket', ticket: id, port: port2, staysOn }, [port2]);
    else keepTicket(id, port2, staysOn);
}

export function dropTicket(id, maker) {
    if (threadId()) self.postMessage({ type: 'aktor-ticket-drop', ticket: id, maker });
    else pickUp(id, maker, letGo);
}

export function takeTicket(id, maker) {
    const thread = globalThis[Symbol.for('aktor.thread')];
    const port = new Promise(resolve => {
        if (thread) {
            thread.asked.set(id, resolve);
            self.postMessage({ type: 'aktor-ticket-take', ticket: id, maker });
        } else {
            pickUp(id, maker, resolve);
        }
    });

    const take = { left: false, got: undefined };
    take.object = port.then(async port => {
        if (port) take.got = await unpack(port);
        if (take.left) await stop(take.got);
        return take.got;
    });

    // Nobody waits for one that was dropped half way, but the worker can't go to sleep before it's stopped.
    thread?.waitsFor(take.object);
    return take;
}

export function leaveTicket(take) {
    take.left = true;
    stop(take.got);
}

// `flags` is the whole line to build with. Without it a build that can't have threads looks like a broken page.
export function needsSharedMemory(what, memory, flags) {
    if (memory.buffer.constructor.name !== 'SharedArrayBuffer') {
        throw new Error(what + ' need shared Wasm memory, and this one was built without it. Build it with ' + flags);
    }
}

export function needsIsolation(what) {
    // WebKitGTK can share memory without having a SharedArrayBuffer global.
    if (!globalThis.crossOriginIsolated && typeof SharedArrayBuffer === 'undefined') {
        throw new Error(what + ' need a page with the headers Cross-Origin-Opener-Policy: same-origin '
            + 'and Cross-Origin-Embedder-Policy: require-corp');
    }
}

export function openThread(id, name, program, module, memory, stackAddress, unwinds, flags, open, died) {
    needsSharedMemory('Browser threads', memory, flags);
    needsIsolation('Browser threads');

    program = programUrl(program, globalThis.location.href);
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

    // A slow download looks the same from here, so it goes on waiting.
    const slow = setTimeout(() => {
        console.warn('Aktor: ' + JSON.stringify(name) + ' still waits for its browser thread to load ' + program + ' after 10 seconds. '
            + 'It can be a slow download, or a snippet that awaits something only a page has, like DOMContentLoaded.');
    }, 10000);

    function gone() {
        clearTimeout(slow);
        worker.onmessage = null;
        worker.onerror = null;
        workers.delete(id);
        threadGone(id);
    }

    // Once our script runs it catches its own errors, so this one never got there.
    worker.onerror = event => {
        event.preventDefault();
        URL.revokeObjectURL(url);
        gone();
        died(id, {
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
                open(data.job);
                break;
            case 'aktor-ticket':
                keepTicket(data.ticket, data.port, data.staysOn);
                break;
            case 'aktor-ticket-take':
                // When it crashed after it asked, its next message says so. What a dead worker gets stays open.
                nextTurn(() => pickUp(data.ticket, data.maker, port => {
                    if (workers.has(id)) worker.postMessage({ ticket: data.ticket, port }, port ? [port] : []);
                    else letGo(port);
                }));
                break;
            case 'aktor-ticket-drop':
                pickUp(data.ticket, data.maker, letGo);
                break;
            case 'aktor-died':
                gone();
                died(id, data.error?.loading ? workerError(program, data.error) : data.error, data.ready);
                break;
            case 'aktor-left':
                gone();
                if (data.error) console.error(name, data.error);
                break;
        }
    };
}

// The page is 0.
export function threadId() { return globalThis[Symbol.for('aktor.thread')]?.id ?? 0; }

// The page gets it too when the body that asks never goes back to its event loop.
export function askPage(job) {
    self.postMessage({ type: 'aktor-open', job });
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = recordPanic)]
    pub fn record_panic(message: &str, file: Option<&str>, line: Option<u32>, column: Option<u32>);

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
        open: &Closure<dyn Fn(u32)>,
        died: &Closure<dyn Fn(u32, JsValue, bool)>,
    ) -> Result<(), JsValue>;

    #[wasm_bindgen(js_name = askPage)]
    pub fn ask(job: u32);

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
