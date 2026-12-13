import init, { start_role_worker } from './pkg/worker/aktor_worker_proof.js';

await init();
await start_role_worker();
