const { default: init, start_registration_worker } = await import('./pkg/worker/aktor_worker_proof.js');

await init();
await start_registration_worker(new URL(location.href).searchParams.has('signature'));
