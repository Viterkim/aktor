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

async function call(operation, input) {
    let timer;
    const deadline = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(
            `browser operation timed out: ${operation.toString().slice(0, 160)} (input ${JSON.stringify(input)})`
        )), 20000);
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

        await window.remotePreflightCheck(
            new URL('./setup_worker.js', location.href).href
        );

        return window.trackedWorkers.slice(first).map(worker =>
            worker.lifecycleEvents.filter(event => event !== 'interval')
        );
    });

    assert.deepEqual(events, [[], [], ['setup', 'end']]);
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

    assert.equal(
        await call(async () => {
            return await Promise.race([
                window.cancelConfiguredCheck(
                    new URL('./gate-worker.js?startup_gate', location.href).href
                ),
                new Promise((_, reject) =>
                    setTimeout(
                        () => reject(new Error('configured startup timed out')),
                        5000
                    )
                )
            ]);
        }),
        true
    );
}

async function checkOptionalWorkers() {
    const url = new URL('./group-worker.js', location.href).href;

    const probe = async (name, running, milliseconds = 5000) => {
        let timeout;

        try {
            assert.equal(await Promise.race([
                running,
                new Promise((_, reject) => {
                    timeout = setTimeout(() => reject(new Error(`${name} timed out`)), milliseconds);
                })
            ]), true, name);
        } finally {
            clearTimeout(timeout);
        }
    };

    const bootstrap = new BroadcastChannel('aktor-bootstrap');
    try {
        const result = new Promise(resolve => {
            bootstrap.onmessage = ({ data }) => resolve(data.includes('backup folder is read only'));
        });

        await probe('cleanup error', window.optionalWorkerCheck(
            `${url}?fail_cleanup=true&bootstrap_result`, false
        ));
        await probe('bootstrap receives the end error', result);
    } finally {
        bootstrap.close();
    }

    await probe('optional worker', window.optionalWorkerCheck(url, false));
    await probe('optional crash', window.optionalWorkerCheck(url, true));
    await probe('optional group', window.optionalGroupCheck(url), 20000);

    await probe('incompatible owner', window.incompatibleOwnerCheck(
        new URL('./gate-worker.js?cleanup_gate', location.href).href, false
    ));
    await probe('cancelled incompatible owner', window.incompatibleOwnerCheck(
        new URL('./gate-worker.js?raw_startup_gate', location.href).href, true
    ));
}

async function checkClosure() {
    for (const bytes of [false, true]) {
        for (const cleanup of [false, true]) {
            const result = await call(
                async ({ bytes, cleanup }) => {
                    const url = new URL('./gate-worker.js', location.href);

                    if (cleanup) {
                        url.searchParams.set('cleanup_gate', 'true');
                    }

                    await window.closureCheck(url.href, bytes, cleanup, false);

                    return window.trackedWorkers.at(-1).lifecycleEvents;
                },
                { bytes, cleanup }
            );

            assert.deepEqual(result, ['cleanup']);
        }
    }

    assert.equal(
        await call(() =>
            window.closureCheck(
                new URL('./gate-worker.js', location.href).href,
                false,
                false,
                true
            )
        ),
        true
    );
}

export async function beforeReload(token) {
    const response = await fetch('/__aktor_check');
    assert.equal(await response.text(), token);

    await checkPreflight();
    await checkStartup();
    await checkOptionalWorkers();
    await checkClosure();

    assert.equal(
        await call(() =>
            window.liveSessionsCheck(new URL('./group-worker.js', location.href).href)
        ),
        true
    );

    assert.equal(await call(() => window.localSetupCheck()), true);
    assert.equal(await call(() => window.pageRunnerCheck()), true);

    const setupWorker = new URL('./setup_worker.js', location.href).href;
    assert.equal(await call(() => window.remoteSetupCheck(setupWorker)), true);

    assert.equal(
        await call(() =>
            Promise.race([
                window.remoteCancelCheck(setupWorker),
                new Promise((_, reject) =>
                    setTimeout(() => reject(new Error('worker startup cancellation timed out')), 5000)
                )
            ])
        ),
        true
    );

    assert.equal(
        await call(() =>
            Promise.race([
                window.bevySetupCheck(),
                new Promise((_, reject) =>
                    setTimeout(() => reject(new Error('Bevy setup check timed out')), 5000)
                )
            ])
        ),
        true
    );

    const registration = await call(async () => {
        const missing = JSON.parse(
            await window.registrationCheck(
                new URL('./missing-operation.js', location.href).href,
                false
            )
        );
        const signature = JSON.parse(
            await window.registrationCheck(
                new URL('./missing-operation.js?signature', location.href).href,
                false
            )
        );
        const role = JSON.parse(
            await window.registrationCheck(
                new URL('./role-worker.js', location.href).href,
                true
            )
        );

        return { missing, signature, role };
    });

    const [, missing] = registration.missing.Err;
    const [, signature] = registration.signature.Err;
    const buildMismatch = /WorkerCause::Build \{ expected: "([0-9a-f]{16})", actual: "([0-9a-f]{16})" \}/;
    for (const report of [missing, signature]) {
        assert.match(report, buildMismatch);
        const [, expected, actual] = report.match(buildMismatch);
        assert.ok(expected !== actual);
    }
    assert.equal(registration.role, 17);
    assert.deepEqual(await call(() => window.setup), { Ok: null });

    assert.equal(
        await call(() =>
            window.serializationShutdownCheck(new URL('./group-worker.js', location.href).href)
        ),
        true
    );

    for (const prepared of [false, true]) {
        for (const sameWorker of [false, true]) {
            assert.equal(await call(([prepared, sameWorker]) => window.workerFailureCheck(
                new URL('./gate-worker.js', location.href).href,
                prepared,
                sameWorker
            ), [prepared, sameWorker]), true);
        }
    }

    for (const dropWorker of [false, true]) {
        assert.equal(await call(dropWorker => window.deferredReplyCheck(
            new URL('./group-worker.js', location.href).href,
            dropWorker
        ), dropWorker), true);
    }

    for (const mode of [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]) {
        const before = window.trackedWorkers.length;
        const result = await call(async mode => {
            let timer;

            try {
                const timedOut = new Promise((_, reject) => {
                    timer = setTimeout(
                        () => reject(new Error(`group ${mode} did not finish`)),
                        5000
                    );
                });
                const completed = window.groupCheck(
                    new URL('./group-worker.js', location.href).href,
                    mode
                );

                return JSON.parse(await Promise.race([completed, timedOut]));
            } finally {
                clearTimeout(timer);
            }
        }, mode);

        assert.equal(result.hook_count, Number(mode !== 6));
        if (mode === 0) {
            assert.equal(result.ordinary_error, true);
            assert.equal(result.failed, false);
        } else {
            assert.equal(result.failed, true);
        }
        if (mode === 1 || mode === 3) {
            const causes = result.report.match(/^AktorFailureSource::Actor \{ name: "(?:storage|audio)".+$/gm) ?? [];
            const panic = mode === 1 ? 'group worker died' : 'crashed during shutdown';

            assert.equal(window.trackedWorkers.length - before, 2);
            assert.equal(causes.length, 1);
            assert.match(causes[0], /name: "storage".*AktorPhase::Call.*::operation".*group\/page\.rs:\d+:\d+/);
            assert.equal(result.report.split(panic).length - 1, 1);
            assert.deepEqual(result.report.match(/^Cleanup was interrupted for .+$/gm), [
                'Cleanup was interrupted for storage'
            ]);
            assert.equal(result.report.includes('RefCell already borrowed'), false);
        }
        if (mode === 2) {
            assert.equal(result.report.split('storage exceeded its shutdown grace').length - 1, 1);
            assert.equal(result.report.includes('audio exceeded its shutdown grace'), false);
        }

        if (mode === 9 || mode === 10) {
            for (const cause of ['primary before the cut', 'call stopped because its dependency closed']) {
                assert.equal(result.report.split(cause).length - 1, 1);
            }
            assert.equal(result.report.includes('cleanup notification failed at post 1'), mode === 10);
            assert.equal(result.report.split('RespondErr').length - 1, Number(mode === 10));
        }
        if (mode === 6) {
            assert.match(result.report, buildMismatch);
        }
        if (mode === 7) {
            assert.equal(result.report.includes('cleanup data refused'), false);
        }
        if (mode === 5 || mode === 8) {
            assert.match(result.report, /worker \[saved\]\n +WorkerError \{ cause: WorkerCause::Codec \}( @ [^\n]+)?\n/);
            assert.match(result.report, /caller: Some\("worker\/src\/group\/page\.rs:\d+:\d+"\)/);
        }
        if (mode === 5) {
            assert.match(result.report, /ReadInputErr @ worker\/src\/group\.rs:\d+:\d+/);
            assert.equal(result.report.split('input refused').length - 1, 1);
        }
        if (mode === 8) {
            assert.equal(result.report.split('output refused').length - 1, 1);
        }

        console.log('group', mode, JSON.stringify(result));
    }

    for (const mode of [0, 1, 2]) {
        console.log('group startup', mode);
        assert.equal(
            await call(
                mode =>
                    window.groupStartupCheck(
                        new URL('./group-worker.js', location.href).href,
                        mode
                    ),
                mode
            ),
            true
        );
    }

    assert.equal(
        await call(() =>
            window.groupListenerCheck(new URL('./group-worker.js', location.href).href)
        ),
        true
    );
    assert.equal(
        await call(() =>
            window.typedSetupCheck(new URL('./group-worker.js?fail_setup', location.href).href)
        ),
        true
    );

    const absentPreference = await call(async () => JSON.parse(await client.read('absent')));
    assert.deepEqual(absentPreference.Err[0], { Missing: 'absent' });

    assert.deepEqual(
        await call(async () => JSON.parse(await client.write('volume', '0.7'))),
        { Ok: '0.7' }
    );
}

export async function afterReload() {
    assert.equal(await call(() => client.volume_at_open), '0.7');
    assert.deepEqual(await call(async () => JSON.parse(await client.read('volume'))), {
        Ok: '0.7'
    });

    const result = await call(async () => {
        const a = new RTCPeerConnection({ iceServers: [] });
        const b = new RTCPeerConnection({ iceServers: [] });

        a.onicecandidate = event => {
            if (event.candidate) {
                b.addIceCandidate(event.candidate);
            }
        };

        b.onicecandidate = event => {
            if (event.candidate) {
                a.addIceCandidate(event.candidate);
            }
        };

        const received = [];
        const remote = new Promise(resolve => {
            b.ondatachannel = event => {
                event.channel.onmessage = message => {
                    if (message.data === 'done') {
                        event.channel.send('ack');
                        return;
                    }
                    const sent = JSON.parse(message.data);

                    received.push({ ...sent, received: performance.now(), arrived: Date.now() });
                };

                resolve(event.channel);
            };
        });

        const channel = a.createDataChannel('chat');
        const opened = new Promise(resolve => {
            channel.onopen = resolve;
        });

        await a.setLocalDescription(await a.createOffer());
        await b.setRemoteDescription(a.localDescription);
        await b.setLocalDescription(await b.createAnswer());
        await a.setRemoteDescription(b.localDescription);
        await Promise.all([opened, remote]);

        let ticks = 0;
        const timer = setInterval(() => {
            ticks += 1;
            channel.send(JSON.stringify({ id: ticks, sent: performance.now() }));
        }, 20);

        const [start, end] = JSON.parse(await client.occupy(700));
        clearInterval(timer);

        const acknowledged = new Promise(resolve => {
            channel.onmessage = event => {
                if (event.data === 'ack') resolve();
            };
        });
        channel.send('done');
        await acknowledged;

        channel.close();
        a.close();
        b.close();

        return {
            ticks,
            received: received.length,
            during: received.filter(message => message.arrived >= start && message.arrived < end).length,
            worstLatency: Math.max(...received.map(message => message.received - message.sent)),
            elapsed: end - start
        };
    });

    assert.equal(result.received, result.ticks, JSON.stringify(result));
    assert.ok(result.during > 0, JSON.stringify(result));
    console.log('OPFS reload and DataChannel during blocking SQLite owner:', JSON.stringify(result));

    const order = await call(async () => {
        const result = [];

        const held = await holdSqlite();
        const first = held.reply.then(() => result.push('held'));
        const second = client
            .read('volume')
            .then(value => result.push(['read', JSON.parse(value)]));

        while (JSON.parse(client.outstanding())[0] < 2) {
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

        const outstanding = JSON.parse(client.outstanding());
        const waiting = client.write('after pressure', 'done');
        held.release();
        await held.reply;

        return { admitted, outstanding, saved: JSON.parse(await waiting) };
    });

    assert.equal(pressure.admitted, 31);
    assert.equal(pressure.outstanding[0], 32);
    assert.deepEqual(pressure.saved, { Ok: 'done' });

    await stopClient();

    const latest = await call(async () => {
        window.client = await Client.limited(new URL('./worker.js', location.href).href, 4, 1024);

        return JSON.parse(await client.latest_sequence());
    });
    const [current, missing, nextValue, ended, capacity] = latest;
    assert.deepEqual(missing.Err[0], { Missing: 'absent' });
    assert.deepEqual([current, nextValue, ended, capacity], [
        { Ok: '0.9' }, { Ok: '0.9' }, true, 4
    ]);

    const [rejected, following] = await call(async () => JSON.parse(await client.rejection()));
    assert.match(rejected, /invalid input/);
    assert.deepEqual(following, { Ok: '0.9' });
    assert.equal(await call(() => client.large()), 8 * 1024 * 1024);

    assert.deepEqual(
        await call(async () => {
            const result = JSON.parse(await client.submitted());
            window.client = await Client.limited(new URL('./worker.js', location.href).href, 4, 1024);
            return result;
        }),
        [true, 0, true]
    );

    const secondTab = window.open(location.href);
    assert.ok(secondTab, 'second tab did not open');

    const deadline = performance.now() + 15000;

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
        await client.hold_until_close();

        while (!client.executing()) {
            await new Promise(resolve => setTimeout(resolve, 1));
        }

        const admitted = client.abandon('shutdown write');

        const result = JSON.parse(await client.close_now());

        window.client = await Client.open(new URL('./worker.js', location.href).href);

        return [admitted, result, JSON.parse(await client.read('abandoned'))];
    });

    assert.deepEqual(shutdown, [true, { Ok: null }, { Ok: 'shutdown write' }]);

    await stopClient();

    const bytes = await call(async () => {
        window.client = await Client.limited(new URL('./worker.js', location.href).href, 32, 1024);

        const held = await holdSqlite();

        let admitted = 0;

        for (let i = 0; i < 100; i++) {
            if (client.abandon('x'.repeat(500))) {
                admitted++;
            }
        }

        const count = JSON.parse(client.outstanding());

        held.release();
        await held.reply;
        await stopClient();

        window.client = await Client.open(new URL('./worker.js', location.href).href);
        const timeout = await holdSqlite(() => client.timed_hold(100));
        const timed = JSON.parse(await timeout.reply);
        const retained = JSON.parse(client.outstanding());
        timeout.release();

        await stopClient();

        window.client = await Client.open(new URL('./worker.js', location.href).href);

        return { admitted, count, timed, retained };
    });

    assert.equal(bytes.admitted, 1);
    assert.equal(bytes.count[0], 2);
    assert.ok(bytes.count[1] <= 1024);
    assert.deepEqual(bytes.timed, { Err: 100 });
    assert.equal(bytes.retained[0], 1);

    const dropped = await call(async () => {
        const owner = client.clone_client();
        const held = await holdSqlite(() => owner.hold());

        const admitted = client.abandon('last owner write');
        client.free();
        held.release();
        await held.reply;
        const saved = JSON.parse(await owner.read('abandoned'));
        assert.deepEqual(saved, { Ok: 'last owner write' });
        const finished = JSON.parse(await owner.close_now());
        owner.free();

        window.client = await Client.open(new URL('./worker.js', location.href).href);

        return [admitted, finished, JSON.parse(await client.read('abandoned'))];
    });

    assert.deepEqual(dropped, [true, { Ok: null }, { Ok: 'last owner write' }]);

    // Group checks above exercise owner loss without panicking in the frontend.
    await stopClient();

    assert.equal(
        await call(() =>
            window.sqliteListenerCheck(new URL('./worker.js', location.href).href)
        ),
        true
    );

    const mismatch = await call(async () => {
        try {
            await Client.open(new URL('./mismatch.js', location.href).href);
            throw new Error("mismatched worker started");
        } catch (error) {
            return JSON.parse(error);
        }
    });

    assert.match(mismatch.Err[1], /Version \{ expected: 0, actual: 1/);
    console.log(
        'Chromium' +
            ': admission, latest, exclusive startup, graceful cleanup, group failure and explicit timeout passed.'
    );
}
