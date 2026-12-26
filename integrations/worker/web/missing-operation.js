const { default: init, start_registration_worker } = await import('./pkg/worker/aktor_worker_proof.js');

await init();
await start_registration_worker(location.search);
