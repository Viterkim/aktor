use super::*;
use crate::{group::page, open_worker, page_app, worker_setup};
use aktor::{
    dispatch::{DataCodec, Transport},
    latest::{SendLatest, WorkerSession},
    pakke::{Encode, PakError, Reader, Writer},
};
use futures_util::FutureExt;
use std::{panic::Location, pin::pin};
use tokio::sync::mpsc::unbounded_channel;

struct RejectedInput(bool);
impl Encode for RejectedInput {
    type Bytes = Vec<u8>;

    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        if self.0 {
            writer.write(&"not a number")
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

    let preflight = worker_setup::<WrongConfig>("preflight", program, config.initial);
    match open_worker(preflight, Duration::from_secs(1)).await {
        Err((_, report)) if report.contains("WorkerCause::Build { different:") => {}
        Err(error) => er_bail!("expected WorkerCause::Build for the wrong config", error),
        Ok(_) => er_bail!("worker started with the wrong config"),
    }

    let ((client, _), app) = open_worker(setup(program, config), Duration::from_secs(1))
        .await
        .er("start counter")?;

    assert_eq!(add(&client, 1).await, Ok(8));
    app.close_now().await.er("close counter")?;
    Ok(true)
}

const NORMAL: Config = Config {
    initial: 0,
    fail_start: false,
    fail_end: false,
    setup_delay: 0,
};

fn setup(program: &str, config: Config) -> AktorWebWorkerNew<Counter> {
    worker_setup("remote counter", program, config)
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
    let app = page_app(Duration::from_secs(5));
    let small = Config {
        initial: 17,
        ..NORMAL
    };
    let small = aktor_start(&app, setup(program, small)).await;
    let (small, opened_small) = small.er("start small")?;

    let big = Config {
        initial: 23,
        ..NORMAL
    };
    let big = aktor_start(&app, setup(program, big)).await;
    let (big, opened_big) = big.er("start big")?;

    assert!(app.closed().now_or_never().is_none());
    assert_eq!((opened_small, opened_big), (17, 23));
    assert_eq!(add(&small, 3).await, Ok(20));
    assert_eq!(add(&big, 4).await, Ok(27));

    app.close_now().await.er("close counters")?;

    for latest in [false, true] {
        for remote in [false, true] {
            let config = Config {
                fail_end: true,
                ..NORMAL
            };
            let rejected = setup(program, config);
            let ((counter, _), app) = open_worker(rejected, Duration::from_secs(5))
                .await
                .er("start rejected counter")?;
            let counter = &counter;
            let mut running = wait(counter, 20).push();
            let mut queued = add(counter, 3).push();

            let mut request = pin!(async {
                let operation = AktorOperation {
                    name: add::NAME,
                    caller: Location::caller(),
                };
                let input = RejectedInput(remote);

                if latest {
                    let (sender, mut output) =
                        <&AktorWebWorker<Counter> as WorkerSession<
                            Counter,
                            RejectedInput,
                            u32,
                            (),
                            DataCodec,
                        >>::open_session(counter, operation);

                    sender.send(input);
                    output.next().await.expect("required worker stream ended")
                } else {
                    Transport::<Counter, RejectedInput, u32>::request(counter, operation, input)
                        .await
                }
            });
            let closed = tokio::select! {
                _ = &mut request => panic!("required worker returned after rejection"),
                closed = app.closed() => closed,
            };
            let (_, report) = closed.unwrap_err();
            let cause = if remote {
                "extra bytes"
            } else {
                "invalid input"
            };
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
    let ((counter, _), app) = open_worker(setup(program, config), Duration::from_millis(300))
        .await
        .er("start counter")?;

    let counter = &counter;
    if add(counter, 3).await != Ok(5) || add(counter, 0).await != Err(false) {
        er_bail!("expected Ok(5) and Err(false) from remote add calls");
    }

    drop(wait(counter, 20).push());

    page::wait_for_worker_event("interval")
        .await
        .er("wait for remote interval")?;
    let (value, before, after) = inspect(counter).await;

    if value != 6 || before != after + 1 {
        er_bail!("wrong remote counter value or hook count");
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

    let closed = app.close_now().await;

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
    let ((counter, _), app) = open_worker(failing, Duration::from_millis(300))
        .await
        .er("start failing cleanup counter")?;

    let counter = &counter;
    let completion = app.closed();
    let (input, mut output) = add::latest(counter);

    input.send(3);

    let closed = app.close_now().await;

    if output.next().now_or_never() != Some(Some(Ok(3))) {
        er_bail!("remote cleanup failure hid a completed latest result");
    }

    drop(input);

    let (Err((_, report)), Err((_, completed))) = (closed, completion.await) else {
        er_bail!("remote cleanup report was lost");
    };
    assert_eq!(completed, report);
    assert_eq!(report.matches("CloseErr").count(), 1, "{report}");

    let app = page_app(Duration::from_millis(300));
    let fail_start = Config {
        fail_start: true,
        ..NORMAL
    };
    let attempt = aktor_start(&app, setup(program, fail_start)).await;
    let failed = attempt.err().er("remote setup failure was lost")?;

    if !matches!(
        failed.0,
        AktorStartError::Failed(CounterErr::SetupErr { count: 0 })
    ) {
        er_bail!("the worker's startup error was lost");
    }

    assert_eq!(failed.1.matches("SetupErr").count(), 1, "{}", failed.1);

    let (tell, mut heard) = unbounded_channel();
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(move |(_, report)| drop(tell.send(report))),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_millis(300)),
        process: AktorProcess::KeepRunning,
    });
    let config = Config {
        initial: 17,
        fail_start: true,
        setup_delay: 1,
        ..NORMAL
    };
    let starting = page::begin(aktor_start(&app, setup(program, config)));
    page::wait_for_worker_event("failing init")
        .await
        .er("wait for failing init")?;
    drop(starting);
    let report = heard.recv().await.er("cancelled startup lost its error")?;
    assert_eq!(report.matches("SetupErr").count(), 1, "{report}");
    assert!(report.contains("count: 17"), "{report}");

    let legacy = program.replace("setup_worker.js", "setup_legacy_worker.js");

    let attempt = open_worker(setup(&legacy, NORMAL), Duration::from_millis(300));
    match attempt.await {
        Err((AktorStartError::NeverRan, report))
            if report.contains("WorkerCause::UnexpectedMessage") => {}
        Err(error) => er_bail!("expected UnexpectedMessage from the legacy worker", error),
        Ok(_) => er_bail!("configuration was silently ignored by a legacy worker"),
    }

    Ok(true)
}
