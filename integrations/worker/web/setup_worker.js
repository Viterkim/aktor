import init, { start_setup_worker } from './pkg/worker/aktor_worker_proof.js';

await init();

await start_setup_worker();
