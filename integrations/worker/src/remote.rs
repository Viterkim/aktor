use aktor::{
    data::{DataError, Reader, Writer},
    dispatch::DataCodec,
    latest::{SendLatest, Session},
    operation::Operation,
    *,
};
use er::*;
use futures_util::FutureExt;
use std::{cell::Cell, rc::Rc, time::Duration};
use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = "
export function note_setup() {
    postMessage({ proof: 'setup' });
}

export function note_setup_failure() {
    postMessage({ proof: 'failing init' });
}

export function note_end() {
    postMessage({ proof: 'end' });
}
")]
extern "C" {
    fn note_setup();
    fn note_setup_failure();
    fn note_end();
}

#[derive(Clone, AktorData)]
struct Config {
    initial: u32,
    fail_start: bool,
    fail_end: bool,
    setup_delay: u32,
}

struct RejectedInput(bool);
impl AktorData for RejectedInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        if self.0 {
            Ok(())
        } else {
            Err(DataError::new("invalid input"))
        }
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(Self(true))
    }
}

struct Counter {
    value: Rc<Cell<u32>>,
    before: usize,
    after: usize,
    interval: bool,
}
impl AktorWorkerContract for Counter {
    type State = Self;
    type Role = ();
    type Config = Config;
    type Ready = u32;
    type StartError = CounterErr;
    type EndError = CounterErr;
}

#[aktor(latest)]
async fn add(counter: &mut Counter, by: u32) -> Result<u32, bool> {
    if by == 0 {
        return Err(false);
    }

    counter.value.set(counter.value.get() + by);
    Ok(counter.value.get())
}

#[aktor]
async fn inspect(counter: &Counter) -> (u32, usize, usize, bool) {
    (
        counter.value.get(),
        counter.before,
        counter.after,
        counter.interval,
    )
}

#[derive(Debug, Clone, PartialEq, Eq, AktorData)]
struct Buffer {
    data: Vec<u8>,
}

#[aktor(latest)]
async fn echo(_: &Counter, buffer: Buffer) -> Buffer {
    buffer
}

#[derive(AktorData, Debug, Clone, PartialEq, Eq)]
struct DataBuffer {
    data: Vec<u8>,
    #[aktor(skip)]
    cache: String,
}

#[derive(AktorData, Clone, PartialEq)]
struct Packed {
    flags: Vec<bool>,
    values: Vec<f64>,
    bytes: [u8; 16],
    switches: [bool; 9],
}

#[aktor]
async fn packed(_: &Counter, value: Packed) -> Packed {
    value
}

#[aktor(latest)]
async fn echo_data(_: &Counter, mut buffer: DataBuffer) -> Result<DataBuffer, String> {
    if !buffer.cache.is_empty() {
        return Err("local cache crossed the worker boundary".into());
    }

    buffer.cache = "worker cache".into();
    Ok(buffer)
}

#[aktor(latest)]
async fn bytes(counter: &Counter, size: u32) -> Vec<u8> {
    vec![counter.value.get() as u8; size as usize]
}

#[aktor]
async fn checksum_data(_: &Counter, buffer: DataBuffer) -> u64 {
    buffer.data.iter().map(|byte| *byte as u64).sum()
}

#[aktor]
async fn wait(counter: &mut Counter, millis: u32) -> u32 {
    gloo_timers::future::TimeoutFuture::new(millis).await;
    counter.value.set(counter.value.get() + 1);
    counter.value.get()
}

#[derive(Er, AktorData)]
enum CounterErr {
    SetupErr { count: u32 },
    CloseErr { count: u32 },
}

#[wasm_bindgen]
pub async fn start_setup_worker() -> Result<(), JsValue> {
    worker::serve_setup::<Counter>(|config| {
        note_setup();
        let start = async move || -> ErResult<_, CounterErr> {
            if config.setup_delay != 0 {
                crate::group::note_configured();
            }

            gloo_timers::future::TimeoutFuture::new(config.setup_delay).await;

            if config.fail_start {
                note_setup_failure();
                er_bail!(CounterErr::setup_err(config.initial));
            }

            let state = Counter {
                value: Rc::new(Cell::new(config.initial)),
                before: 0,
                after: 0,
                interval: false,
            };

            Ok(AktorReady {
                state,
                ready: config.initial,
            })
        };

        AktorServe {
            start: aktor::AktorStart::Try(start),
            end: move |counter: Counter| -> Result<(), (CounterErr, String)> {
                note_end();

                if counter.before != counter.after || config.fail_end {
                    er_bail!(CounterErr::close_err(counter.value.get()), std::fmt::Error);
                }

                Ok(())
            },
            hooks: AktorHooks {
                intervals: vec![AktorInterval::new(
                    Duration::from_millis(5),
                    async |counter: &mut Counter| {
                        counter.interval = true;
                    },
                )],
                before_each: |counter: &mut Counter, _: operation::Operation| {
                    counter.before += 1;
                },
                after_each: |counter: &mut Counter, _: operation::Operation| {
                    counter.after += 1;
                },
            },
        }
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn remote_preflight_check(program: String) -> Result<bool, JsValue> {
    Ok(remote_preflight(&program).await.er_report()?)
}

#[derive(Er)]
pub struct RemotePreflightErr {
    pub msg: &'static str,
}
async fn remote_preflight(program: &str) -> ErResult<bool, RemotePreflightErr> {
    struct WrongConfig;
    impl AktorWorkerContract for WrongConfig {
        type State = Counter;
        type Role = ();
        type Config = u32;
        type Ready = u32;
        type StartError = CounterErr;
        type EndError = CounterErr;
    }

    struct WrongState;
    impl AktorWorkerContract for WrongState {
        type State = u32;
        type Role = ();
        type Config = Config;
        type Ready = u32;
        type StartError = CounterErr;
        type EndError = CounterErr;
    }

    #[derive(Er)]
    pub enum RejectedErr {
        Passed,
        MissingDiagnostic { diagnostic: String },
    }
    async fn rejected<C: AktorWorkerContract>(
        program: &str,
        config: C::Config,
        options: worker::Options,
        diagnostic: &str,
    ) -> ErResult<(), RejectedErr> {
        let client = aktor_start(AktorSetup {
            actors: crate::worker_setup::<C>("preflight", program, config, options),
            grace: Duration::from_secs(1),
            on_close: |_| {},
        });

        match client.await {
            Err((_, report)) if report.contains(diagnostic) => Ok(()),
            // C's start error has no Send bound to go below ours, the report carries it
            Err((_, report)) => {
                let error = RejectedErr::missing_diagnostic(diagnostic);
                er_bail!(error.er_save("report", report))
            }
            Ok(_) => er_bail!(RejectedErr::Passed),
        }
    }

    let config = Config {
        initial: 7,
        fail_start: false,
        fail_end: false,
        setup_delay: 0,
    };

    let build = "WorkerCause::Build { expected:";
    rejected::<WrongConfig>(program, config.initial, crate::options(), build)
        .await
        .er("wrong config")?;

    rejected::<WrongState>(program, config.clone(), crate::options(), build)
        .await
        .er("wrong state")?;

    let (group, _) = aktor_start(AktorSetup {
        actors: setup(program, config),
        grace: std::time::Duration::from_secs(1),
        on_close: |_| {},
    })
    .await
    .er("start counter")?;
    let client = group.clone();

    assert_eq!(add(&client, 1).await, Ok(8));
    group.close_now().await.into_result().er("close counter")?;
    Ok(true)
}

fn setup(program: &str, config: Config) -> AktorWorkerNew<Counter> {
    AktorWorkerNew {
        name: "remote counter".into(),
        kind: AktorKind::BrowserWebWorker::<Counter>(program, AktorStuck::Kill),
        config,
        options: crate::options(),
    }
}

#[wasm_bindgen]
pub async fn remote_setup_check(program: String) -> Result<bool, JsValue> {
    Ok(remote_setup(&program).await.er_report()?)
}

#[derive(Er)]
pub struct RemoteSetupErr {
    pub msg: &'static str,
}
async fn remote_setup(program: &str) -> ErResult<bool, RemoteSetupErr> {
    let spawned = aktor::aktor_start(aktor::AktorSetup {
        actors: (
            setup(
                program,
                Config {
                    initial: 17,
                    fail_start: false,
                    fail_end: false,
                    setup_delay: 0,
                },
            ),
            setup(
                program,
                Config {
                    initial: 23,
                    fail_start: false,
                    fail_end: false,
                    setup_delay: 0,
                },
            ),
        ),
        grace: std::time::Duration::from_secs(5),
        on_close: |_| {},
    });
    let (group, opened) = spawned.await.er("start counters")?;

    assert!(futures_util::FutureExt::now_or_never(group.wait_until_closed()).is_none());
    assert_eq!(opened, (17, 23));
    let handles = &*group;
    assert_eq!(add(&handles.0, 3).await, Ok(20));
    assert_eq!(add(&handles.1, 4).await, Ok(27));

    let report = group.close_now().await;

    assert!(!report.failed(), "{report}");

    assert_eq!(
        group.wait_until_closed().await.to_string(),
        report.to_string()
    );

    let terminated = aktor_start(AktorSetup {
        actors: setup(
            program,
            Config {
                initial: 0,
                fail_start: false,
                fail_end: false,
                setup_delay: 0,
            },
        ),
        on_close: |_| {},
        grace: Duration::from_secs(5),
    });
    let (terminated, _) = terminated.await.er("start terminated counter")?;
    crate::group::fail_transport();
    let report = terminated.wait_until_closed().await;

    assert!(report.failed());

    for latest in [false, true] {
        for remote in [false, true] {
            for fail_end in [false, true] {
                let rejected = aktor_start(AktorSetup {
                    actors: setup(
                        program,
                        Config {
                            initial: 0,
                            fail_start: false,
                            fail_end,
                            setup_delay: 0,
                        },
                    ),
                    on_close: |_| {},
                    grace: Duration::from_secs(5),
                });
                let (rejected, _) = rejected.await.er("start rejected counter")?;
                let mut running = wait(&*rejected, 20).send().await;
                let mut queued = add(&*rejected, 3).send().await;
                let request = async {
                    if latest {
                        let (sender, mut output) = <&worker::Worker<Counter> as Session<
                            Counter,
                            RejectedInput,
                            u32,
                            (),
                            DataCodec,
                        >>::session(
                            &*rejected,
                            Operation {
                                name: add::NAME,
                                caller: std::panic::Location::caller(),
                            },
                            async |_: &mut Counter, _: RejectedInput| 0,
                        );

                        sender.send(RejectedInput(remote));
                        output.next().await.expect("required worker stream ended")
                    } else {
                        aktor::dispatch::Transport::<Counter, RejectedInput, u32>::request(
                            &*rejected,
                            aktor::operation::Operation {
                                name: add::NAME,
                                caller: core::panic::Location::caller(),
                            },
                            RejectedInput(remote),
                        )
                        .await
                    }
                };
                let mut request = Box::pin(request);
                let report = tokio::select! {
                    _ = &mut request => panic!("required worker returned after rejection"),
                    report = rejected.wait_until_closed() => report,
                };
                assert!(report.failed(), "{report}");
                assert_eq!(running.try_take(), Some(1));
                assert_eq!(queued.try_take(), Some(Ok(4)));

                assert_eq!(
                    report.to_string().matches("CloseErr").count(),
                    usize::from(fail_end)
                );

                if fail_end {
                    assert!(report.to_string().contains("CloseErr"));
                }
            }
        }
    }

    let actors = aktor_start(AktorSetup {
        actors: setup(
            program,
            Config {
                initial: 2,
                fail_start: false,
                fail_end: false,
                setup_delay: 0,
            },
        ),
        on_close: |_| {},
        grace: Duration::from_millis(300),
    });
    let (actors, _) = actors.await.er("start counter")?;

    if add(&actors, 3).await != Ok(5) || add(&actors, 0).await != Err(false) {
        er_bail!("remote calls changed their domain results");
    }

    let timed = wait(&actors, 20).timeout(Duration::from_millis(1)).await;

    if !matches!(timed, Err(AktorTimeoutError { .. })) {
        er_bail!("remote timeout did not expire after admission");
    }

    let (value, before, after, interval) = inspect(&actors).await;

    if value != 6 || before != after + 1 || !interval {
        er_bail!("remote state, hooks or interval did not run");
    }

    assert_eq!(bytes(&actors, 256 * 1024).await, vec![6; 256 * 1024]);

    for size in [17, 768 * 1024, 0, 5 * 1024 * 1024, 31, 256 * 1024] {
        assert_eq!(bytes(&actors, size).await, vec![6; size as usize]);
    }

    let (large_input, mut large_output) = bytes::latest(&actors);

    large_input.send(256 * 1024);
    assert_eq!(large_output.next().await, Some(vec![6; 256 * 1024]));
    drop((large_input, large_output));

    let buffer = Buffer {
        data: (0..256 * 1024).map(|value| value as u8).collect(),
    };

    assert_eq!(echo(&actors, buffer.clone()).await, buffer);

    let input = Packed {
        flags: (0..19).map(|value| value % 3 == 0).collect(),
        values: vec![0.0, -0.0, 0.75, f64::INFINITY],
        bytes: core::array::from_fn(|index| index as u8),
        switches: [true, false, true, false, true, false, true, false, true],
    };

    if packed(&actors, input.clone()).await != input {
        er_bail!("packed data changed during the worker call");
    }

    let input = DataBuffer {
        data: buffer.data.clone(),
        cache: "parent cache".into(),
    };
    let expected = DataBuffer {
        data: input.data.clone(),
        cache: String::new(),
    };

    assert_eq!(
        echo_data(&actors, input.clone()).await.unwrap(),
        expected.clone()
    );

    let reply = echo_data(&actors, input.clone()).send().await;
    assert_eq!(reply.await, Ok(expected.clone()));

    let reply = echo_data(&actors, input.clone()).send().await;
    assert_eq!(reply.await, Ok(expected.clone()));

    let (data_sender, mut data_results) = echo_data(&actors, input).latest();
    assert_eq!(
        data_results.next().await.transpose().unwrap(),
        Some(expected.clone())
    );

    data_sender.send(DataBuffer {
        data: vec![37; 32],
        cache: "another cache".into(),
    });
    assert_eq!(
        data_results.next().await.transpose().unwrap(),
        Some(DataBuffer {
            data: vec![37; 32],
            cache: String::new()
        })
    );
    for size in [0, 768 * 1024, 13, 256 * 1024] {
        let data: Vec<_> = (0..size).map(|index| index as u8).collect();

        data_sender.send(DataBuffer {
            data: data.clone(),
            cache: String::new(),
        });
        assert_eq!(
            data_results.next().await.transpose().unwrap(),
            Some(DataBuffer {
                data,
                cache: String::new(),
            })
        );
    }

    drop(data_sender);
    assert_eq!(data_results.next().await.transpose().unwrap(), None);

    for size in [768 * 1024, 0, 1_048_576, 12] {
        let data: Vec<_> = (0..size).map(|index| index as u8).collect();
        let expected = data.iter().map(|byte| *byte as u64).sum::<u64>();

        assert_eq!(
            checksum_data(
                &actors,
                DataBuffer {
                    data,
                    cache: String::new(),
                },
            )
            .await,
            expected
        );
    }

    let (input, mut output) = echo::latest(&actors);

    input.send(buffer.clone());
    assert_eq!(output.next().await, Some(buffer));
    drop((input, output));

    let (input, mut output) = add::latest(&actors);

    input.send(4);

    let report = actors.close_now().await;

    if report.failed()
        || output.next().await.transpose().unwrap() != Some(10)
        || output.next().await.is_some()
    {
        let error = RemoteSetupErr::new("remote shutdown failed");
        er_bail!(error.er_save("report", report.to_string()));
    }

    drop(input);

    let actors = aktor_start(AktorSetup {
        actors: setup(
            program,
            Config {
                initial: 0,
                fail_start: false,
                fail_end: true,
                setup_delay: 0,
            },
        ),
        on_close: |_| {},
        grace: Duration::from_millis(300),
    });
    let (actors, _) = actors.await.er("start failing cleanup counter")?;

    let completion = actors.wait_until_closed();
    let (input, mut output) = add::latest(&actors);

    input.send(3);

    let report = actors.close_now().await;

    if output.next().now_or_never() != Some(Some(Ok(3))) {
        er_bail!("remote cleanup failure hid a completed latest result");
    }

    drop(input);

    if !report.failed()
        || !format!("{report}").contains("CloseErr")
        || format!("{}", completion.await) != format!("{report}")
    {
        er_bail!("remote cleanup report was lost");
    }
    assert_eq!(report.to_string().matches("CloseErr").count(), 1);

    let (closed, received) = tokio::sync::oneshot::channel();
    let attempt = aktor_start(AktorSetup {
        actors: (
            setup(
                program,
                Config {
                    initial: 0,
                    fail_start: false,
                    fail_end: true,
                    setup_delay: 0,
                },
            ),
            setup(
                program,
                Config {
                    initial: 0,
                    fail_start: true,
                    fail_end: false,
                    setup_delay: 0,
                },
            ),
        ),
        on_close: move |report| closed.send(report).unwrap(),
        grace: Duration::from_millis(300),
    });
    let failed = attempt.await.err().er("remote setup failure was lost")?;

    if !matches!(
        failed.0,
        aktor::AktorStartError::Initializer {
            error: AktorBranch::Second(CounterErr::SetupErr { count: 0 }),
            ..
        }
    ) {
        er_bail!("the second worker's startup error was lost");
    }

    assert_eq!(failed.1.matches("SetupErr").count(), 1);

    assert!(received.await.is_err());

    let (closed, received) = tokio::sync::oneshot::channel();
    let starting = aktor_start(AktorSetup {
        actors: setup(
            program,
            Config {
                initial: 17,
                fail_start: true,
                fail_end: false,
                setup_delay: 1,
            },
        ),
        on_close: move |report| closed.send(report).unwrap(),
        grace: Duration::from_millis(300),
    });
    // The worker has crossed its await and is returning the error in this turn.
    crate::group::wait_for_proof("failing init")
        .await
        .er("wait for failing init")?;
    drop(starting);
    let report = received.await.er("close notification")?.to_string();
    assert_eq!(report.matches("SetupErr").count(), 1, "{report}");
    assert!(report.contains("count: 17"), "{report}");

    let legacy = program.replace("setup_worker.js", "setup_legacy_worker.js");

    let attempt = aktor_start(AktorSetup {
        actors: setup(
            &legacy,
            Config {
                initial: 2,
                fail_start: false,
                fail_end: false,
                setup_delay: 0,
            },
        ),
        on_close: |_| {},
        grace: Duration::from_millis(300),
    });
    match attempt.await {
        Err((_, report)) if report.contains("WorkerCause::Protocol") => {}
        Err(error) => er_bail!("legacy worker refused for another reason", error),
        Ok(_) => er_bail!("configuration was silently ignored by a legacy worker"),
    }

    Ok(true)
}

#[wasm_bindgen]
pub async fn remote_cancel_check(program: String) -> Result<bool, JsValue> {
    Ok(remote_cancel(&program).await.er_report()?)
}

#[derive(Er)]
pub struct RemoteCancelErr {
    pub msg: &'static str,
}
async fn remote_cancel(program: &str) -> ErResult<bool, RemoteCancelErr> {
    let (done, report) = tokio::sync::oneshot::channel();
    let started = aktor::aktor_start(aktor::AktorSetup {
        actors: setup(
            program,
            Config {
                initial: 0,
                fail_start: false,
                fail_end: false,
                setup_delay: 10_000,
            },
        ),
        grace: Duration::from_millis(300),
        on_close: move |r| done.send(r).unwrap(),
    });

    let mut ready = Box::pin(started);

    if ready.as_mut().now_or_never().is_some() {
        er_bail!("remote setup finished before its delay");
    }

    drop(ready);
    assert!(!report.await.unwrap().failed());

    let (closed, finished) = tokio::sync::oneshot::channel();
    let started = aktor_start(AktorSetup {
        actors: setup(
            program,
            Config {
                initial: 0,
                fail_start: false,
                fail_end: false,
                setup_delay: 10_000,
            },
        ),
        on_close: move |report| closed.send(report).unwrap(),
        grace: Duration::from_millis(300),
    });

    crate::group::wait_for_proof("configured")
        .await
        .er("wait for configured worker")?;
    drop(started);

    assert!(!finished.await.unwrap().failed());
    Ok(crate::group::shutdown_started())
}
