// wasm-bindgen looks these up as soon as its module loads, even for diagnostic strings.
const codecs = `
globalThis.TextDecoder ??= class {
    decode(bytes = []) {
        let encoded = '';
        for (const byte of bytes) encoded += '%' + byte.toString(16).padStart(2, '0');
        return decodeURIComponent(encoded);
    }
};

globalThis.TextEncoder ??= class {
    encode(text = '') {
        const bytes = encodeURIComponent(text).replace(/%([0-9A-F]{2})/g,
            (_, byte) => String.fromCharCode(parseInt(byte, 16)));
        return Uint8Array.from(bytes, c => c.charCodeAt(0));
    }
};
`;

const processor = `
const scope = globalThis[Symbol.for('aktor.audio')] = {};
const players = new Set();
let control;
let crashes;
let unwinds;
let wasm;
let retired = false;

function stopped() {
    throw new Error('audio worklet already stopped');
}

function retire(outcome) {
    retired = true;
    control.onmessage = null;
    for (const player of players) player.detach();

    if (wasm) {
        for (const name of Object.keys(wasm)) {
            if (typeof wasm[name] === 'function') wasm[name] = stopped;
        }
    }

    control.postMessage(outcome);
    control.close();
    control = null;
}

// With unwind Rust cleans up behind an exception from JS too, so only this player is over.
function unwound(error) {
    if (error?.name === 'PanicError') return true;

    const broken = error instanceof WebAssembly.RuntimeError
        || /^(Maximum call stack|too much recursion)/.test(error?.message);
    return unwinds && !broken;
}

function failure(error) {
    const panicked = scope.panicOf?.(error, wasm?.__aktor_thread_panicking());
    if (panicked) return panicked;

    return {
        message: String(error?.message ?? error), stack: error?.stack,
        filename: error?.fileName, lineno: error?.lineNumber, colno: error?.columnNumber,
    };
}

function trap(error, first) {
    if (crashes) Atomics.add(crashes, 1, 1);
    retire({ type: 'trapped', error: failure(error), first });
}

function boot({ module, memory, gate, unwinds: caught }) {
    crashes = gate;
    unwinds = caught;
    // A worker might be on wasm-bindgen's temporary stack. Only a worker may wait.
    const state = Atomics.compareExchange(gate, 0, 0, 1);
    if (state === 2) throw new Error('An earlier browser thread broke while it started, so nothing new can start until you reload the page.');
    if (state) {
        control.postMessage({ type: 'busy' });
        return;
    }

    const Instance = WebAssembly.Instance;
    try {
        // wasm-bindgen keeps the exports in callback closures. Make them revocable
        // before returning the stack and thread locals to the shared heap.
        WebAssembly.Instance = class extends Instance {
            constructor(code, imports) {
                super(code, imports);
                if (code === module) {
                    wasm = { ...this.exports };
                    // Every thread shares wasm-bindgen's flag for a trap, and only this one would be broken.
                    if (wasm.__instance_terminated) wasm.__instance_terminated = { value: NaN };
                    Object.defineProperty(this, 'exports', { value: wasm });
                }
            }
        };
        const instance = bindings.initSync({ module, memory });
        if (instance !== wasm || wasm.memory !== memory) {
            throw new Error('audio worklet did not import the shared memory');
        }
    } finally {
        WebAssembly.Instance = Instance;
        Atomics.store(gate, 0, 0);
        Atomics.notify(gate, 0);
    }

    const tls = wasm.__tls_base.value;
    const stack = wasm.__stack_alloc.value;
    if (!tls || !stack) throw new Error('audio worklet has no thread stack or TLS');
    control.postMessage({ type: 'ready', tls, stack });
}

function supervise(options, port) {
    control = port;
    control.onmessage = ({ data }) => {
        if (retired) return;
        try {
            if (data === 'boot') boot(options);
            if (data === 'close') {
                bindings.__aktor_audio_close();
                retire({ type: 'retired' });
            }
        } catch (error) {
            trap(error);
        }
    };
}

class AktorProcessor extends AudioWorkletProcessor {
    constructor({ processorOptions: options }) {
        super();
        if (options.module) {
            supervise(options, this.port);
            return;
        }
        if (retired) {
            this.port.close();
            return;
        }

        players.add(this);
        this.id = options.id;
        this.inputs = options.inputs;
        this.outputs = options.outputs;
        this.frames = globalThis.renderQuantumSize || 128;
        this.offset = this.frames * this.inputs;
        this.port.onmessage = ({ data }) => {
            if (retired || this.ended) return;
            if (data === 'start' && !this.samples) this.start();
            if (data === 'stop') this.finish();
        };
        this.start();
    }

    start() {
        try {
            const address = bindings.__aktor_audio_start(this.id, sampleRate, this.frames);
            if (!address) {
                this.port.postMessage({ type: 'busy' });
                return;
            }

            // Growing shared memory keeps the old view valid for this fixed allocation.
            const count = this.frames * (this.inputs + this.outputs);
            this.samples = new Float32Array(wasm.memory.buffer, address, count);
            this.port.postMessage({ type: 'ready' });
        } catch (error) {
            if (error instanceof WebAssembly.RuntimeError) trap(error);
            else this.finish(failure(error));
        }
    }

    process(inputs, outputs) {
        if (retired || this.ended) return false;
        if (!this.samples) return true;

        try {
            const input = inputs[0];
            const connected = this.inputs > 0 && input.length > 0;
            if (connected) {
                for (let channel = 0; channel < this.inputs; channel++) {
                    const source = input[channel];
                    for (let frame = 0; frame < this.frames; frame++) {
                        this.samples[frame * this.inputs + channel] = source[frame];
                    }
                }
            }

            bindings.__aktor_audio_process(this.id, connected, currentFrame);

            const output = outputs[0];
            for (let channel = 0; channel < this.outputs; channel++) {
                const target = output[channel];
                for (let frame = 0; frame < this.frames; frame++) {
                    target[frame] = this.samples[this.offset + frame * this.outputs + channel];
                }
            }
            return true;
        } catch (error) {
            if (unwound(error)) this.finish(failure(error));
            else trap(error);
            return false;
        }
    }

    finish(error) {
        try {
            bindings.__aktor_audio_stop(this.id);
        } catch (cleanup) {
            trap(cleanup, error && { id: this.id, error });
            return;
        }

        this.port.postMessage({ type: 'ended', error });
        this.detach();
    }

    detach() {
        // Firefox can still call process() while an upstream node is playing.
        this.ended = true;
        this.samples = null;
        this.port.onmessage = null;
        this.port.close();
        players.delete(this);
    }
}

if (typeof bindings.initSync !== 'function' || typeof bindings.__aktor_audio_start !== 'function') {
    throw new Error('Missing wasm-bindgen exports in the AudioWorklet.');
}
registerProcessor('aktor-audio', AktorProcessor);
`;

function script(source) {
    return URL.createObjectURL(new Blob([source], { type: 'text/javascript' }));
}

function processorError(event) {
    return {
        message: event.error?.message || event.message || 'audio processor failed',
        stack: event.error?.stack,
        filename: event.filename, lineno: event.lineno, colno: event.colno,
    };
}

function moduleError(program, error) {
    return {
        message: 'Could not load ' + program + ' in the AudioWorklet. '
            + 'The module runs before Rust starts, without window, document or location. '
            + 'Dynamic import() is unavailable there, including top level await import(...). '
            + 'For a bundle, serve the whole pkg folder including snippets/ and point globalThis.aktorProgram '
            + 'at the JS bindings. Check the worklet console for the failing import. '
            + (error?.message || ''),
        stack: error?.stack, filename: error?.fileName ?? program,
        lineno: error?.lineNumber, colno: error?.columnNumber,
    };
}

// Two copies of the bindings on a page still share one processor registry per context.
const engineKey = Symbol.for('aktor.audio.engine');

export async function registerAudio(context, program, module, memory, leader, stackAddress, unwinds) {
    const url = await program;

    if (!globalThis.isSecureContext) throw new Error('Audio worklets need HTTPS or localhost');
    if (!context.audioWorklet) throw new Error('This browser does not support AudioWorklet');
    if (context.state === 'closed') throw new Error('AudioContext already closed');
    if (!leader.__wbindgen_thread_destroy || !leader.__tls_base || !leader.__stack_alloc) {
        throw new Error('Missing wasm-bindgen thread exports for audio worklet cleanup');
    }

    let engine = context[engineKey];
    if (!engine) {
        const gate = new Int32Array(memory.buffer, stackAddress, 2);
        engine = new Engine(context, url, module, memory, leader, gate, unwinds);
        context[engineKey] = engine;
    }

    if (engine.memory !== memory || engine.program !== url) {
        throw new Error('AudioContext already runs a different Wasm program');
    }

    await engine.ready;
    return engine;
}

class Engine {
    constructor(context, program, module, memory, leader, gate, unwinds) {
        this.context = context;
        this.program = program;
        this.memory = memory;
        this.nodes = new Set();

        // statechange is too late. Chromium can tear down the worklet in close() itself.
        const close = context.close;
        const release = () => {
            delete context[engineKey];
            this.owner = null;
            this.memory = null;

            const closing = this.closing;
            if (context.close === shutdown) context.close = closing ? () => closing : close;
        };
        const shutdown = () => this.closing ??= this.shutdown()
            .finally(() => close.call(context))
            .finally(release);
        context.close = shutdown;

        this.ready = this.boot(module, memory, leader, gate, unwinds).catch(error => {
            if (!this.owner && !this.closing) release();
            throw error;
        });
    }

    async boot(module, memory, leader, gate, unwinds) {
        const codec = script(codecs);
        const url = script(`
            import ${JSON.stringify(codec)};
            import * as bindings from ${JSON.stringify(this.program)};
            ${processor}
        `);

        let owner;
        let loaded = false;
        try {
            await this.context.audioWorklet.addModule(url);
            loaded = true;
            if (this.closing || this.context.state === 'closed') {
                throw new Error('AudioContext closed during setup');
            }

            // This port stays open even when the last player has stopped.
            owner = new AudioWorkletNode(this.context, 'aktor-audio', {
                numberOfInputs: 0,
                processorOptions: { module, memory, gate, unwinds },
            });
        } catch (error) {
            if (this.closing || this.context.state === 'closed') throw error;

            // Some browsers report the failed import only when we try
            // to create a node for a processor that never registered.
            if (loaded && error?.name !== 'InvalidStateError') throw error;
            throw moduleError(this.program, error);
        } finally {
            URL.revokeObjectURL(url);
            URL.revokeObjectURL(codec);
        }
        this.owner = owner;

        let retired;
        this.retired = new Promise(resolve => { retired = resolve; });

        return new Promise((resolve, reject) => {
            const finish = (error, first) => {
                this.failure = error;
                owner.onprocessorerror = null;
                owner.port.onmessage = null;
                owner.port.close();
                for (const node of this.nodes) node.finish(error, first);
                if (error) reject(error);
                retired(error);
            };

            owner.onprocessorerror = event => finish(processorError(event));
            owner.port.onmessage = ({ data }) => {
                switch (data.type) {
                    case 'busy':
                        owner.port.postMessage('boot');
                        break;
                    case 'ready':
                        this.tls = data.tls;
                        this.stack = data.stack;
                        resolve();
                        break;
                    case 'trapped':
                        finish(data.error, data.first);
                        break;
                    case 'retired':
                        // The worklet revoked its exports and won't touch this stack again.
                        try {
                            leader.__wbindgen_thread_destroy(this.tls, this.stack, 0);
                        } catch (error) {
                            finish(error);
                            return;
                        }
                        finish();
                        break;
                }
            };
            owner.port.postMessage('boot');
        });
    }

    async shutdown() {
        if (!this.owner) return;
        await this.ready;
        if (this.failure) throw this.failure;

        this.owner.port.postMessage('close');
        const error = await this.retired;
        if (error) throw error;
    }
}

export class AudioControl {
    constructor(engine, id, inputs, outputs) {
        if (engine.closing) throw new Error('AudioContext is closing');
        if (engine.failure) {
            throw new Error('Something broke the audio thread of this AudioContext, so the next player needs a new one. '
                + engine.failure.message);
        }

        const node = new AudioWorkletNode(engine.context, 'aktor-audio', {
            numberOfInputs: inputs ? 1 : 0,
            numberOfOutputs: outputs ? 1 : 0,
            outputChannelCount: outputs ? [outputs] : [],
            channelCountMode: 'explicit',
            channelInterpretation: inputs > 2 ? 'discrete' : 'speakers',
            channelCount: inputs || 1,
            processorOptions: { id, inputs, outputs },
        });
        this.node = node;
        engine.nodes.add(this);

        let complete;
        this.done = new Promise(resolve => { complete = resolve; });
        this.ready = new Promise((resolve, reject) => {
            let started = false;
            this.finish = (error, first) => {
                engine.nodes.delete(this);
                this.stopping = true;
                node.removeEventListener('processorerror', onError);
                node.port.removeEventListener('message', onMessage);
                this.finish = null;

                const errors = [];
                if (first?.id === id) errors.push(first.error);
                if (error) errors.push(error);
                if (!started && !errors.length) errors.push(new Error('AudioContext closed during startup'));

                for (const cleanup of [() => node.port.close(), () => node.disconnect(), () => this.release()]) {
                    try {
                        cleanup();
                    } catch (failure) {
                        errors.push(failure);
                    }
                }
                this.release = null;

                if (!started) reject(errors);
                complete(errors.length ? errors : undefined);
            };

            const onError = event => this.finish(processorError(event));
            const onMessage = ({ data }) => {
                if (data?.type === 'ready') {
                    started = true;
                    resolve();
                }
                if (data?.type === 'busy' && !this.stopping) node.port.postMessage('start');
                if (data?.type === 'ended') this.finish(data.error);
            };
            node.addEventListener('processorerror', onError);
            node.port.addEventListener('message', onMessage);
            node.port.start();
        });
    }

    stop() {
        if (this.stopping) return;
        this.stopping = true;
        this.node.port.postMessage('stop');
    }
}
