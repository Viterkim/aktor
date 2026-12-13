import init, { start_worker } from './pkg/worker/aktor_worker_proof.js';

await init();

await start_worker();
