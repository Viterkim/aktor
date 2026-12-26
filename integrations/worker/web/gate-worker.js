const parameters = new URL(location.href).searchParams;

globalThis.aktorCleanupGate = parameters.has('cleanup_gate');
globalThis.aktorGate = new Promise(resolve => {
    globalThis.addEventListener('message', event => {
        if (event.data === 'release') {
            event.stopImmediatePropagation();
            resolve();
        }
    });
});

const raw = parameters.has('raw_startup_gate');
if (raw || parameters.has('startup_gate')) {
    const worker = await import('./pkg/worker/aktor_worker_proof.js');

    await worker.default();
    if (raw) {
        await worker.start_raw_unready_worker();
    } else {
        await worker.start_unready_worker();
    }
} else {
    await import('./group-worker.js');
}
