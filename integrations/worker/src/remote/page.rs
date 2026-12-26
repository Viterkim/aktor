use super::*;
use crate::group::page;
use aktor::{
    dispatch::DataCodec,
    latest::{SendLatest, WorkerSession},
    pakke::{Encode, PakError, Reader, Writer},
};
use futures_util::FutureExt;

struct RejectedInput(bool);
impl Encode for RejectedInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        if self.0 {
            Ok(())
        } else {
            Err(PakError::new("invalid input"))
        }
    }
}
impl Pak for RejectedInput {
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
    impl AktorWebWorkerContract for WrongConfig {
        type Config = u32;
        type Start = AktorWebWorkerStart::TryOpened<u32, CounterErr>;
    }

    let config = Config {
        initial: 7,
        ..NORMAL
    };

    let preflight = crate::worker_setup::<WrongConfig>("preflight", program, config.initial);
    match crate::open_worker(preflight, Duration::from_secs(1), |_| {}).await {
        Err((_, report)) if report.contains("WorkerCause::Build { different:") => {}
        Err(error) => er_bail!("wrong config rejected for another reason", error),
        Ok(_) => er_bail!("worker started with the wrong config"),
    }

    let group = crate::open_worker(setup(program, config), Duration::from_secs(1), |_| {})
        .await
        .er("start counter")?;
    let (client, _) = &*group;

    assert_eq!(add(client, 1).await, Ok(8));
    group.close_now().await.er("close counter")?;
    Ok(true)
}

const NORMAL: Config = Config {
    initial: 0,
    fail_start: false,
    fail_end: false,
    setup_delay: 0,
};

fn setup(program: &str, config: Config) -> AktorWebWorkerNew<Counter> {
    crate::worker_setup("remote counter", program, config)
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
        small: AktorWebWorker<Counter>,
        big: AktorWebWorker<Counter>,
        opened: (u32, u32),
    }

    let group = aktor_main(AktorMainSetup {
        start: async |app| -> ErResult<_, RemoteSetupErr> {
            let small = Config {
                initial: 17,
                ..NORMAL
            };
            let (small, opened_small) = app
                .start(setup(program, small), ())
                .await
                .er("start small")?;

            let big = Config {
                initial: 23,
                ..NORMAL
            };
            let (big, opened_big) = app.start(setup(program, big), ()).await.er("start big")?;

            Ok(Counters {
                small,
                big,
                opened: (opened_small, opened_big),
            })
        },
        grace: Duration::from_secs(5),
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er("start counters")?;

    assert!(group.closed().now_or_never().is_none());
    assert_eq!(group.opened, (17, 23));
    assert_eq!(add(&group.small, 3).await, Ok(20));
    assert_eq!(add(&group.big, 4).await, Ok(27));

    group.close_now().await.er("close counters")?;

    for latest in [false, true] {
        for remote in [false, true] {
            let config = Config {
                fail_end: true,
                ..NORMAL
            };
            let rejected = setup(program, config);
            let rejected = crate::open_worker(rejected, Duration::from_secs(5), |_| {})
                .await
                .er("start rejected counter")?;
            let (counter, _) = &*rejected;
            let mut running = wait(counter, 20).push();
            let mut queued = add(counter, 3).push();
            let request = async {
                if latest {
                    let (sender, mut output) = <&AktorWebWorker<Counter> as WorkerSession<
                        Counter,
                        RejectedInput,
                        u32,
                        (),
                        DataCodec,
                    >>::open_session(
                        counter,
                        AktorOperation {
                            name: add::NAME,
                            caller: std::panic::Location::caller(),
                        },
                    );

                    sender.send(RejectedInput(remote));
                    output.next().await.expect("required worker stream ended")
                } else {
                    aktor::dispatch::Transport::<Counter, RejectedInput, u32>::request(
                        counter,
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
            let closed = tokio::select! {
                _ = &mut request => panic!("required worker returned after rejection"),
                closed = rejected.closed() => closed,
            };
            let report = closed.unwrap_err().1;
            let cause = if remote { "Truncated" } else { "invalid input" };
            assert!(report.contains(cause), "{report}");
            assert_eq!(running.try_take(), Some(1));
            assert_eq!(queued.try_take(), Some(Ok(4)));

            assert_eq!(report.matches("CloseErr").count(), 1, "{report}");
        }
    }

    let config = Config {
        initial: 2,
        ..NORMAL
    };
    let actors = crate::open_worker(setup(program, config), Duration::from_millis(300), |_| {})
        .await
        .er("start counter")?;

    let (counter, _) = &*actors;
    if add(counter, 3).await != Ok(5) || add(counter, 0).await != Err(false) {
        er_bail!("remote calls changed their domain results");
    }

    drop(wait(counter, 20).push());

    page::wait_for_worker_event("interval")
        .await
        .er("wait for remote interval")?;
    let (value, before, after) = inspect(counter).await;

    if value != 6 || before != after + 1 {
        er_bail!("remote state or hooks did not run");
    }

    for size in [
        256 * 1024,
        17,
        768 * 1024,
        0,
        5 * 1024 * 1024,
        31,
        256 * 1024,
    ] {
        assert_eq!(bytes(counter, size).await, noise(6, size));
    }

    let buffer = Buffer {
        data: noise(0, 256 * 1024),
    };
    assert_eq!(echo(counter, buffer.clone()).await, buffer);

    for size in [768 * 1024, 0, 1_048_576, 12] {
        let data = noise(0, size);
        let expected = data.iter().map(|byte| *byte as u64).sum::<u64>();

        assert_eq!(checksum(counter, Buffer { data }).await, expected);
    }

    let (input, mut output) = add::latest(counter);

    input.send(4);

    let closed = actors.close_now().await;

    if closed.is_err()
        || output.next().await.transpose().unwrap() != Some(10)
        || output.next().await.is_some()
    {
        let error = RemoteSetupErr::new("remote shutdown failed");
        er_bail!(error.er_save("report", format!("{closed:?}")));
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

    let (counter, _) = &*actors;
    let completion = actors.closed();
    let (input, mut output) = add::latest(counter);

    input.send(3);

    let closed = actors.close_now().await;

    if output.next().now_or_never() != Some(Some(Ok(3))) {
        er_bail!("remote cleanup failure hid a completed latest result");
    }

    drop(input);

    let (Err((_, report)), Err((_, completed))) = (closed, completion.await) else {
        er_bail!("remote cleanup report was lost");
    };
    assert_eq!(completed, report);
    assert_eq!(report.matches("CloseErr").count(), 1, "{report}");

    let (closed, received) = tokio::sync::oneshot::channel();
    let attempt = aktor_main(AktorMainSetup {
        start: async |app| -> Result<(), (CounterErr, String)> {
            app.start(setup(program, fail_end), ()).await?;

            let fail_start = Config {
                fail_start: true,
                ..NORMAL
            };
            app.start(setup(program, fail_start), ()).await?;

            Ok(())
        },
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(move |report| closed.send(report).unwrap()),
        grace: Duration::from_millis(300),
        process: AktorProcess::KeepRunning,
    });
    let failed = attempt.await.err().er("remote setup failure was lost")?;

    if !matches!(
        failed.0,
        AktorStartError::Failed(CounterErr::SetupErr { count: 0 })
    ) {
        er_bail!("the second worker's startup error was lost");
    }

    assert_eq!(failed.1.matches("SetupErr").count(), 1, "{}", failed.1);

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
    let report = received.await.er("close notification")?.unwrap_err().1;
    assert_eq!(report.matches("SetupErr").count(), 1, "{report}");
    assert!(report.contains("count: 17"), "{report}");

    let legacy = program.replace("setup_worker.js", "setup_legacy_worker.js");

    let attempt = crate::open_worker(setup(&legacy, NORMAL), Duration::from_millis(300), |_| {});
    match attempt.await {
        Err((AktorStartError::NeverRan, report))
            if report.contains("WorkerCause::UnexpectedMessage") => {}
        Err(error) => er_bail!("legacy worker refused for another reason", error),
        Ok(_) => er_bail!("configuration was silently ignored by a legacy worker"),
    }

    Ok(true)
}
