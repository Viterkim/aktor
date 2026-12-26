function equal(actual, expected) {
    if (Object.is(actual, expected)) {
        return true;
    }

    if (
        !actual ||
        !expected ||
        typeof actual !== 'object' ||
        typeof expected !== 'object'
    ) {
        return false;
    }

    if (Array.isArray(actual) !== Array.isArray(expected)) {
        return false;
    }

    const keys = Object.keys(actual);
    const expectedKeys = Object.keys(expected);

    return (
        keys.length === expectedKeys.length &&
        keys.every(key => Object.hasOwn(expected, key) && equal(actual[key], expected[key]))
    );
}

function fail(actual, expected, message) {
    throw new Error(
        message || `expected ${JSON.stringify(expected)}, received ${JSON.stringify(actual)}`
    );
}

const assert = {
    equal(actual, expected, message) {
        if (!Object.is(actual, expected)) {
            fail(actual, expected, message);
        }
    },

    deepEqual(actual, expected, message) {
        if (!equal(actual, expected)) {
            fail(actual, expected, message);
        }
    },

    ok(value, message) {
        if (!value) {
            fail(value, true, message);
        }
    },

    match(value, pattern) {
        if (typeof value !== 'string' || !pattern.test(value)) {
            fail(value, String(pattern));
        }
    }
};

const groupWorker = new URL('./group-worker.js', location.href).href;
const gateWorker = new URL('./gate-worker.js', location.href).href;
const setupWorker = new URL('./setup_worker.js', location.href).href;
const sqliteWorker = new URL('./worker.js', location.href).href;

async function call(operation, input, milliseconds = 120000) {
    let timer;
    const deadline = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(
            `browser operation timed out: ${operation.toString().slice(0, 160)} (input ${JSON.stringify(input)})`
        )), milliseconds);
    });

    try {
        return await Promise.race([operation(input), deadline]);
    } finally {
        clearTimeout(timer);
    }
}

async function stopClient() {
    const report = JSON.parse(await client.close_now());
    assert.deepEqual(report, { Ok: null });
}

async function holdSqlite(start = () => client.hold()) {
    const gate = new BroadcastChannel('aktor-sqlite');

    // Chromium opens the channel in another process, a fast worker can answer before it's there.
    const opened = new Promise(resolve => {
        gate.onmessage = resolve;
    });
    const probe = new BroadcastChannel('aktor-sqlite');
    probe.postMessage('open');
    await opened;
    probe.close();

    const entered = new Promise(resolve => {
        gate.onmessage = resolve;
    });
    const reply = start();
    await entered;

    return {
        reply,
        release() {
            gate.postMessage('release');
            gate.close();
        }
    };
}

async function checkPreflight() {
    const events = await call(async () => {
        const first = window.trackedWorkers.length;

        await window.remotePreflightCheck(setupWorker);

        return window.trackedWorkers.slice(first).map(worker =>
            worker.lifecycleEvents.filter(event => event !== 'interval')
        );
    });

    assert.deepEqual(events, [[], ['setup', 'interval dropped', 'end']]);
}

async function checkSecrets() {
    const { spy, frames } = await import('/spy.js');
    const heard = new Map();
    const channel = new BroadcastChannel('aktor-frames');
    channel.onmessage = ({ data }) => heard.set(data.worker, data.frames);
    window.spyFrame = spy;

    try {
        await call(() => window.secretCheck(new URL('./secret-worker.js', location.href).href));

        const secrets = {
            'page sent': [1, 1, 4, 5],
            'worker got': [1, 1, 4, 5],
            'worker sent': [2, 3, 4, 5, 7],
            'page got': [2, 3, 4, 5, 7],
        };
        const all = () => [...frames(), ...[...heard.values()].flat()];
        const found = () => Object.fromEntries(Object.keys(secrets).map(way => [
            way, all().filter(frame => frame.way === way && frame.secret).map(frame => frame.secret).sort()
        ]));

        const deadline = performance.now() + 60000;
        while (!equal(found(), secrets) && performance.now() < deadline) {
            await new Promise(resolve => setTimeout(resolve, 10));
        }
        assert.deepEqual(found(), secrets);

        for (const frame of all()) {
            assert.equal(frame.wiped, frame.secret !== 0, JSON.stringify(frame));
        }
        assert.ok(all().some(frame => frame.text.includes('visible-1')), 'the plain call had no frame');
    } finally {
        window.spyFrame = undefined;
        channel.close();
    }
}

async function checkStartup() {
    assert.equal(
        await call(async () => {
            const released = await window.cancelStartupCheck(
                new URL('./stall.js', location.href).href
            );
            return released && window.trackedWorkers.at(-1).terminated === true;
        }),
        true
    );

    assert.equal(await call(window.cancelConfiguredCheck, `${gateWorker}?startup_gate`, 60000), true);
}

async function checkOptionalWorkers() {
    const probe = async (name, running) => {
        assert.equal(await call(() => running, name, 60000), true, name);
    };

    const bootstrap = new BroadcastChannel('aktor-bootstrap');
    try {
        const result = new Promise(resolve => {
            bootstrap.onmessage = ({ data }) => resolve(data.includes('backup folder is read only'));
        });

        await probe('cleanup error', window.optionalWorkerCheck(
            `${groupWorker}?fail_cleanup=true&bootstrap_result`, false
        ));
        await probe('bootstrap receives the end error', result);
    } finally {
        bootstrap.close();
    }

    await probe('optional worker', window.optionalWorkerCheck(groupWorker, false));
    await probe('optional crash', window.optionalWorkerCheck(groupWorker, true));
    await probe('optional group', window.optionalGroupCheck(groupWorker));

    await probe('incompatible owner', window.incompatibleOwnerCheck(
        `${gateWorker}?cleanup_gate`, false
    ));
    await probe('cancelled incompatible owner', window.incompatibleOwnerCheck(
        `${gateWorker}?raw_startup_gate`, true
    ));
}

async function checkClosure() {
    for (const cleanup of [false, true]) {
        const result = await call(async cleanup => {
            const url = cleanup ? `${gateWorker}?cleanup_gate=true` : gateWorker;
            await window.closureCheck(url, cleanup, false);

            return window.trackedWorkers.at(-1).lifecycleEvents;
        }, cleanup);

        assert.deepEqual(result, ['cleanup']);
    }

    assert.equal(await call(() => window.closureCheck(gateWorker, false, true)), true);
}

export async function beforeReload(token) {
    const response = await fetch('/__aktor_check');
    assert.equal(await response.text(), token);

    await checkPreflight();
    await checkStartup();
    await checkOptionalWorkers();
    await checkClosure();

    assert.equal(await call(window.liveSessionsCheck, groupWorker), true);
    assert.equal(await call(window.localSetupCheck), true);
    assert.equal(await call(window.pageRunnerCheck), true);
    assert.equal(await call(window.remoteSetupCheck, setupWorker), true);
    assert.equal(await call(window.bevySetupCheck, undefined, 60000), true);

    await call(async () => {
        const missing = new URL('./missing-operation.js', location.href).href;
        for (const url of [missing, `${missing}?signature`]) {
            const result = JSON.parse(await window.registrationCheck(url, false));
            assert.match(result.Err[1], /WorkerCause::Build \{ different: "[^\n]*`signature\(/);
        }

        const unserved = JSON.parse(await window.registrationCheck(`${missing}?unserved`, false));
        assert.match(unserved.Err[1], /`SERVED` is false/);

        const role = new URL('./role-worker.js', location.href).href;
        assert.equal(JSON.parse(await window.registrationCheck(role, true)), 17);
    });
    assert.deepEqual(window.setup, { Ok: null });

    assert.equal(await call(window.serializationShutdownCheck, groupWorker), true);

    for (const sameWorker of [false, true]) {
        assert.equal(await call(same => window.workerFailureCheck(gateWorker, same), sameWorker), true);
    }

    for (const dropWorker of [false, true]) {
        assert.equal(await call(drop => window.deferredReplyCheck(groupWorker, drop), dropWorker), true);
    }

    // wasm-bindgen only puts `PanicError` in a build with panic=unwind.
    const unwinds = await call(async () =>
        (await (await fetch('./pkg/worker/aktor_worker_proof.js')).text()).includes('PanicError')
    );

    for (const mode of [
        'panic_call', 'panic_hook', 'panic_stop', 'panic_late_stop',
        'panic_end', 'panic_start', 'panic_start_stop',
    ]) {
        const result = await call(mode => window.panicCheck(groupWorker, mode), mode);
        const { report, ms, grace_ms } = JSON.parse(result);

        assert.equal(report.match(/panicked at/g)?.length, 1, report);
        assert.equal(
            report.includes('end ran anyway'),
            unwinds && !['panic_end', 'panic_start', 'panic_start_stop'].includes(mode),
            report
        );
        assert.ok(ms < grace_ms, `${mode} took the grace, ${ms} ms`);
    }

    const closed = JSON.parse(await call(() => window.panicCheck(groupWorker, 'close_itself')));
    assert.match(closed.report, /AktorPhase::Call.*::operation[^]*self\.close\(\)[^]*end ran anyway/);
    assert.ok(closed.ms < closed.grace_ms, `self.close() took the grace, ${closed.ms} ms`);

    await checkSecrets();

    for (const mode of [0, 1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13]) {
        const result = JSON.parse(await call(mode => window.groupCheck(groupWorker, mode), mode, 60000));

        assert.equal(result.failed, mode !== 0);
        if (mode === 0) assert.equal(result.ordinary_error, true);

        if (mode === 1 || mode === 3) {
            const causes = result.report.match(/^AktorFailureSource::Actor \{ name: "(?:storage|audio)".+$/gm) ?? [];
            const panic = mode === 1 ? 'group worker died' : 'crashed during shutdown';

            assert.equal(causes.length, 1);
            assert.match(causes[0], /name: "storage".*AktorPhase::Call.*::operation"/);
            assert.equal(result.report.split(panic).length - 1, 1);
            assert.deepEqual(
                result.report.match(/^Cleanup was interrupted for .+$/gm) ?? [],
                unwinds ? [] : ['Cleanup was interrupted for storage']
            );
        }
        if (mode === 2) {
            assert.equal(result.report.split('storage exceeded its shutdown grace').length - 1, 1);
            assert.equal(result.report.includes('audio exceeded its shutdown grace'), false);
        } else if (mode !== 9 && mode !== 10) {
            // The job in 11 panics on its own, so the call beside it still runs in a worker that unwinds.
            const hangs = unwinds && mode === 11;
            assert.equal(result.report.includes('exceeded its shutdown grace'), hangs, result.report);
        }

        if (mode === 9 || mode === 10) {
            for (const cause of ['primary before the cut', 'call stopped because its dependency closed']) {
                assert.equal(result.report.split(cause).length - 1, 1);
            }
            assert.equal(result.report.includes('cleanup notification failed at post 1'), mode === 10);
            assert.equal(result.report.split('SendFrameErr').length - 1, Number(mode === 10));
        }
        if (mode === 7) {
            assert.equal(result.report.includes('cleanup data refused'), false);
        }
        if (mode === 11 || mode === 12) {
            const crash = result.report.match(/^AktorFailureSource::Actor \{ name: "storage".+$/m)[0];
            assert.equal(crash.includes('AktorPhase::Call'), mode === 12);
        }
        if (mode === 13) {
            assert.match(result.report, /cleanup notification failed at post 1/);
        }
        if (mode === 5 || mode === 8) {
            assert.match(result.report, /the worker reported \[saved\]\n +WorkerCause::Codec( @ [^\n]+)?\n/);
            const refused = mode === 5 ? 'input refused' : 'output refused';
            assert.equal(result.report.split(refused).length - 1, 1);
        }

        console.log('group', mode, JSON.stringify(result));
    }

    assert.equal(await call(window.groupStartupCheck, groupWorker), true);
    assert.equal(await call(window.replyCheck, groupWorker), true);

    const absentPreference = JSON.parse(await call(() => client.read('absent')));
    assert.deepEqual(absentPreference.Err[0], { Missing: 'absent' });

    assert.deepEqual(
        JSON.parse(await call(() => client.write('volume', '0.7'))),
        { Ok: '0.7' }
    );
}

export async function afterReload() {
    assert.equal(client.volume_at_open, '0.7');

    const order = await call(async () => {
        const result = [];

        const held = await holdSqlite();
        const first = held.reply.then(() => result.push('held'));
        const second = client
            .read('volume')
            .then(value => result.push(['read', JSON.parse(value)]));

        while (client.outstanding() < 2) {
            await new Promise(resolve => setTimeout(resolve, 0));
        }

        held.release();
        await Promise.all([first, second]);

        return result;
    });

    assert.deepEqual(order, [
        'held',
        ['read', { Ok: '0.7' }]
    ]);

    const pressure = await call(async () => {
        const held = await holdSqlite();
        let admitted = 0;

        for (let i = 0; i < 200; i++) {
            if (client.abandon('value ' + i)) {
                admitted++;
            }
        }

        const outstanding = client.outstanding();
        const waiting = client.write('after pressure', 'done');
        held.release();
        await held.reply;

        return { admitted, outstanding, saved: JSON.parse(await waiting) };
    });

    assert.equal(pressure.admitted, 200);
    assert.equal(pressure.outstanding, 1);
    assert.deepEqual(pressure.saved, { Ok: 'done' });

    await stopClient();

    const latest = await call(async () => {
        window.client = await Client.limited(sqliteWorker, 4);

        return JSON.parse(await client.latest_sequence());
    });
    const [current, missing, nextValue, ended, capacity] = latest;
    assert.deepEqual(missing.Err[0], { Missing: 'absent' });
    assert.deepEqual([current, nextValue, ended, capacity], [
        { Ok: '0.9' }, { Ok: '0.9' }, true, 4
    ]);

    assert.deepEqual(JSON.parse(await call(() => client.waiting())), { Ok: '0.9' });

    assert.deepEqual(
        await call(async () => {
            const result = JSON.parse(await client.submitted());
            window.client = await Client.limited(sqliteWorker, 4);
            return result;
        }),
        [true, 0, true]
    );

    const secondTab = window.open(location.href);
    assert.ok(secondTab, 'second tab did not open');

    const deadline = performance.now() + 60000;

    while (!secondTab.ready) {
        if (performance.now() >= deadline) {
            throw new Error('second tab startup timed out');
        }

        await new Promise(resolve => setTimeout(resolve, 10));
    }

    const [locked] = secondTab.setup.Err;

    assert.equal(locked, 'Busy');
    secondTab.close();

    const shutdown = await call(async () => {
        client.hold_until_close();

        while (!client.executing()) {
            await new Promise(resolve => setTimeout(resolve, 1));
        }

        const admitted = client.leave('shutdown write');

        const result = JSON.parse(await client.close_now());

        window.client = await Client.open(sqliteWorker);

        return [admitted, result, JSON.parse(await client.read('abandoned'))];
    });

    assert.deepEqual(shutdown, [true, { Ok: null }, { Ok: 'shutdown write' }]);

    const dropped = await call(async () => {
        const owner = client.clone_client();
        const held = await holdSqlite(() => owner.hold());

        const admitted = client.leave('last owner write');
        client.free();
        held.release();
        await held.reply;
        const saved = JSON.parse(await owner.read('abandoned'));
        assert.deepEqual(saved, { Ok: 'last owner write' });
        const finished = JSON.parse(await owner.close_now());
        owner.free();

        window.client = await Client.open(sqliteWorker);

        return [admitted, finished, JSON.parse(await client.read('abandoned'))];
    });

    assert.deepEqual(dropped, [true, { Ok: null }, { Ok: 'last owner write' }]);

    await stopClient();

    const mismatch = await call(async () => {
        try {
            await Client.open(new URL('./mismatch.js', location.href).href);
        } catch (error) {
            return JSON.parse(error);
        }

        throw new Error('mismatched worker started');
    });

    assert.match(mismatch.Err[1], /Version \{ expected: \d+, actual: 0/);
    console.log('Chromium passed admission, latest, exclusive startup, graceful cleanup and group failure.');
}
