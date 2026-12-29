(() => {
    const NativeWorker = globalThis.Worker;

    globalThis.trackedWorkers = [];
    globalThis.Worker = class extends NativeWorker {
        constructor(...args) {
            super(...args);

            this.lifecycleEvents = [];
            this.shutdownRequests = 0;
            this.lifecycle = new EventTarget();

            globalThis.trackedWorkers.push(this);

            this.addEventListener('message', event => {
                globalThis.spyFrame?.('page got', event.data);
                const name = event.data?.lifecycleEvent;

                if (name) {
                    this.lifecycleEvents.push(name);
                    this.lifecycle.dispatchEvent(new Event(name));
                    event.stopImmediatePropagation();
                }
            });
        }

        waitForLifecycleEvent(name) {
            if (this.lifecycleEvents.includes(name)) return Promise.resolve();

            return new Promise(resolve => {
                this.lifecycle.addEventListener(name, resolve, { once: true });
            });
        }

        postMessage(message, ...args) {
            if (message instanceof ArrayBuffer && new Uint8Array(message)[0] === 1) {
                this.shutdownRequests++;
            }

            globalThis.spyFrame?.('page sent', message);
            super.postMessage(message, ...args);
        }

        terminate() {
            this.terminated = true;
            super.terminate();
        }
    };

    globalThis.aktorGateRelease = () =>
        globalThis.trackedWorkers.at(-1).postMessage('release');
})();

globalThis.waitForPageReady = async () => {
    const deadline = performance.now() + 180000;

    while (!window.ready) {
        if (performance.now() >= deadline) {
            throw new Error('page startup timed out');
        }

        await new Promise(resolve => setTimeout(resolve, 10));
    }
};
