use super::*;
use crate::group::page;
use aktor::{
    dispatch::DataCodec,
    latest::{SendLatest, Session},
    pakke::{PakError, Reader, Writer},
};
use futures_util::FutureExt;

struct RejectedInput(bool);
impl Pak for RejectedInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        if self.0 {
            Ok(())
        } else {
            Err(PakError::new("invalid input"))
        }
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        Ok(Self(true))
    }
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
    }

    #[derive(Er)]
    pub enum RejectedErr {
        Passed,
        MissingDiagnostic { diagnostic: String },
    }
    async fn rejected<C: AktorWorkerContract>(
        program: &str,
        config: C::Config,
        options: AktorWorkerOptions,
        diagnostic: &str,
    ) -> ErResult<(), RejectedErr> {
        let preflight = crate::worker_setup::<C>("preflight", program, config, options);

        match crate::open_worker(preflight, Duration::from_secs(1), |_| {}).await {
            Err((_, report)) if report.contains(diagnostic) => Ok(()),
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

    let build = "WorkerCause::Build { different:";
    rejected::<WrongConfig>(program, config.initial, crate::options(), build)
        .await
        .er("wrong config")?;

    let group = crate::open_worker(setup(program, config), Duration::from_secs(1), |_| {})
        .await
        .er("start counter")?;
    let client = group.clone();

    assert_eq!(add(&client, 1).await, Ok(8));
    group.close_now().await.into_result().er("close counter")?;
    Ok(true)
}

const NORMAL: Config = Config {
    initial: 0,
    fail_start: false,
    fail_end: false,
    setup_delay: 0,
};

fn setup(program: &str, config: Config) -> AktorWorkerNew<Counter> {
    AktorWorkerNew {
        name: "remote counter".into(),
        program: program.into(),
        stuck: AktorStuck::Kill,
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
    struct Counters {
        small: AktorWorker<Counter>,
        big: AktorWorker<Counter>,
        opened: (u32, u32),
    }

    let group = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<_, RemoteSetupErr> {
            let small = Config {
                initial: 17,
                ..NORMAL
            };
            let (small, opened_small) = app
                .start(setup(program, small).opened(), ())
                .await
                .er("start small")?;

            let big = Config {
                initial: 23,
                ..NORMAL
            };
            let (big, opened_big) = app
                .start(setup(program, big).opened(), ())
                .await
                .er("start big")?;

            Ok(Counters {
                small,
                big,
                opened: (opened_small, opened_big),
            })
        },
        grace: Duration::from_secs(5),
        on_close: |_| {},
    })
    .await
    .er("start counters")?;

    assert!(futures_util::FutureExt::now_or_never(group.wait_until_closed()).is_none());
    assert_eq!(group.opened, (17, 23));
    assert_eq!(add(&group.small, 3).await, Ok(20));
    assert_eq!(add(&group.big, 4).await, Ok(27));

    let report = group.close_now().await;

    assert!(!report.failed(), "{report}");

    assert_eq!(
        group.wait_until_closed().await.to_string(),
        report.to_string()
    );

    let terminated = crate::open_worker(setup(program, NORMAL), Duration::from_secs(5), |_| {})
        .await
        .er("start terminated counter")?;
    page::fail_transport();
    let report = terminated.wait_until_closed().await;

    assert!(report.failed());

    for latest in [false, true] {
        for remote in [false, true] {
            for fail_end in [false, true] {
                let config = Config { fail_end, ..NORMAL };
                let rejected = setup(program, config);
                let rejected = crate::open_worker(rejected, Duration::from_secs(5), |_| {})
                    .await
                    .er("start rejected counter")?;
                let mut running = wait(&*rejected, 20).push();
                let mut queued = add(&*rejected, 3).push();
                let request = async {
                    if latest {
                        let (sender, mut output) = <&AktorWorker<Counter> as Session<
                            Counter,
                            RejectedInput,
                            u32,
                            (),
                            DataCodec,
                        >>::session(
                            &*rejected,
                            AktorOperation {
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
                            aktor::AktorOperation {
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
                let report = report.to_string();
                let cause = if remote { "Truncated" } else { "invalid input" };
                assert!(report.contains(cause), "{report}");
                assert_eq!(running.try_take(), Some(1));
                assert_eq!(queued.try_take(), Some(Ok(4)));

                assert_eq!(report.matches("CloseErr").count(), usize::from(fail_end));
            }
        }
    }

    let config = Config {
        initial: 2,
        ..NORMAL
    };
    let actors = crate::open_worker(setup(program, config), Duration::from_millis(300), |_| {})
        .await
        .er("start counter")?;

    if add(&actors, 3).await != Ok(5) || add(&actors, 0).await != Err(false) {
        er_bail!("remote calls changed their domain results");
    }

    drop(wait(&actors, 20).push());

    page::wait_for_worker_event("interval")
        .await
        .er("wait for remote interval")?;
    let (value, before, after) = inspect(&actors).await;

    if value != 6 || before != after + 1 {
        er_bail!("remote state or hooks did not run");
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

    let reply = echo_data(&actors, input.clone()).push();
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

    let fail_end = Config {
        fail_end: true,
        ..NORMAL
    };
    let failing = setup(program, fail_end.clone());
    let actors = crate::open_worker(failing, Duration::from_millis(300), |_| {})
        .await
        .er("start failing cleanup counter")?;

    let completion = actors.wait_until_closed();
    let (input, mut output) = add::latest(&actors);

    input.send(3);

    let report = actors.close_now().await;

    if output.next().now_or_never() != Some(Some(Ok(3))) {
        er_bail!("remote cleanup failure hid a completed latest result");
    }

    drop(input);

    if !report.failed() || completion.await.to_string() != report.to_string() {
        er_bail!("remote cleanup report was lost");
    }
    assert_eq!(report.to_string().matches("CloseErr").count(), 1);

    let (closed, received) = tokio::sync::oneshot::channel();
    let attempt = aktor_main(AktorMainSetup {
        start: async |app| -> Result<(), (CounterErr, String)> {
            app.start(setup(program, fail_end).opened(), ()).await?;

            let fail_start = Config {
                fail_start: true,
                ..NORMAL
            };
            app.start(setup(program, fail_start).opened(), ()).await?;

            Ok(())
        },
        on_close: move |report| closed.send(report).unwrap(),
        grace: Duration::from_millis(300),
    });
    let failed = attempt.await.err().er("remote setup failure was lost")?;

    if !matches!(
        failed.0,
        AktorStartError::Application(CounterErr::SetupErr { count: 0 })
    ) {
        er_bail!("the second worker's startup error was lost");
    }

    assert_eq!(failed.1.matches("SetupErr").count(), 1);

    assert!(received.await.is_err());

    let (closed, received) = tokio::sync::oneshot::channel();
    let config = Config {
        initial: 17,
        fail_start: true,
        setup_delay: 1,
        ..NORMAL
    };
    let starting = page::begin(crate::open_worker(
        setup(program, config),
        Duration::from_millis(300),
        move |report| closed.send(report).unwrap(),
    ));
    page::wait_for_worker_event("failing init")
        .await
        .er("wait for failing init")?;
    drop(starting);
    let report = received.await.er("close notification")?.to_string();
    assert_eq!(report.matches("SetupErr").count(), 1, "{report}");
    assert!(report.contains("count: 17"), "{report}");

    let legacy = program.replace("setup_worker.js", "setup_legacy_worker.js");

    let attempt = crate::open_worker(setup(&legacy, NORMAL), Duration::from_millis(300), |_| {});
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
    let slow = Config {
        setup_delay: 10_000,
        ..NORMAL
    };
    let grace = Duration::from_millis(300);

    let (done, report) = tokio::sync::oneshot::channel();
    let worker = setup(program, slow.clone());
    let started = page::begin(crate::open_worker(worker, grace, move |r| {
        done.send(r).unwrap()
    }));

    drop(started);
    assert!(!report.await.unwrap().failed());

    let (closed, finished) = tokio::sync::oneshot::channel();
    let worker = setup(program, slow);
    let started = page::begin(crate::open_worker(worker, grace, move |report| {
        closed.send(report).unwrap()
    }));

    page::wait_for_worker_event("configured")
        .await
        .er("wait for configured worker")?;
    drop(started);

    assert!(!finished.await.unwrap().failed());
    Ok(page::shutdown_started())
}
