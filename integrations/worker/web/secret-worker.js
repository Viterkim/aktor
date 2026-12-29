import { spy, frames } from './spy.js';

const channel = new BroadcastChannel('aktor-frames');
const worker = crypto.randomUUID();
const reportFrames = () => channel.postMessage({ worker, frames: frames() });

const post = self.postMessage.bind(self);
self.postMessage = (message, ...args) => {
    spy('worker sent', message);
    post(message, ...args);
    queueMicrotask(reportFrames);
};
self.addEventListener('message', ({ data }) => spy('worker got', data));

const { default: init, start_secret_worker } = await import('./pkg/worker/aktor_worker_proof.js');

await init();

await start_secret_worker();
