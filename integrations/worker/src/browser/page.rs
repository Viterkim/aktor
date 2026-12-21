use super::*;
use crate::{
    group::{GroupWorker, page::BadInput},
    preferences::{read::read, write::write},
};
use aktor::{
    dispatch::Transport,
    pakke::{PakError, Reader, Writer},
};
use futures_util::FutureExt;
use std::{
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Waker},
    time::Duration,
};

#[derive(Er)]
pub struct JsonErr;
fn json(value: &impl deser::Serialize) -> ErResult<String, JsonErr> {
    deser_json::to_string(value).er(())
}

pub fn startup_json<E: deser::Serialize>(
    result: Result<(), (AktorStartError<E>, String)>,
) -> ErResult<String, JsonErr> {
    let setup = match result {
        Ok(()) => Ok(()),
        Err((AktorStartError::Application(error), report)) => Err((Some(error), report)),
        Err((AktorStartError::Failed, report)) => Err((None, report)),
    };

    json(&setup)
}

struct CountInput {
    millis: u32,
    encoded: Rc<Cell<usize>>,
    dropped: Rc<Cell<usize>>,
}
impl Pak for CountInput {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        self.encoded.set(self.encoded.get() + 1);
        writer.write(&self.millis)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, PakError> {
        Ok(Self {
            millis: reader.read()?,
            encoded: Rc::default(),
            dropped: Rc::default(),
        })
    }
}

impl Drop for CountInput {
    fn drop(&mut self) {
        self.dropped.set(self.dropped.get() + 1);
    }
}

thread_local! {
    static LATEST: RefCell<Option<read::Sender<worker::AktorWorkerLatestSender<(String,)>>>> = const { RefCell::new(None) };
}

struct LatestWake;
#[allow(clippy::manual_noop_waker)]
impl std::task::Wake for LatestWake {
    fn wake(self: std::sync::Arc<Self>) {}
}
impl Drop for LatestWake {
    fn drop(&mut self) {
        let sender = LATEST.with(|sender| sender.borrow_mut().take());
        drop(sender);
    }
}

#[wasm_bindgen]
pub async fn sqlite_listener_check(url: String) -> Result<bool, JsValue> {
    Ok(sqlite_listener(&url).await.er_report()?)
}

#[derive(Er)]
pub struct SqliteListenerErr;
async fn sqlite_listener(url: &str) -> ErResult<bool, SqliteListenerErr> {
    let preferences = crate::worker_setup::<Database>("preferences", url, (), crate::options());
    let actors = aktor_main(AktorMainSetup {
        start: async |app| app.start(preferences.opened(), ()).await,
        grace: Duration::from_secs(5),
        on_close: async |_| (),
    })
    .await
    .er(())?;
    let (database, _) = &*actors;

    let saved = write(database, "listener-check".into(), "0.8".into()).await;
    let found = read(database, "listener-check".into()).await;
    let missing = read(database, "listener-missing".into()).await;
    let stayed_open = actors.wait_until_closed().now_or_never().is_none();

    let report = actors.close_now().await;

    Ok(saved.as_deref() == Ok("0.8")
        && found.as_deref() == Ok("0.8")
        && matches!(
            missing,
            Err((crate::preferences::StorageError::Missing(_), _))
        )
        && stayed_open
        && !report.failed())
}

#[wasm_bindgen]
pub struct Client {
    #[wasm_bindgen(readonly, getter_with_clone)]
    pub volume_at_open: Option<String>,
    worker: AktorMain<AktorWorker<Database>>,
    url: String,
}
#[wasm_bindgen]
impl Client {
    pub async fn open(url: &str) -> Result<Client, JsValue> {
        Self::limited(url, 32, 4 * 1024 * 1024).await
    }

    pub async fn limited(url: &str, calls: usize, bytes: usize) -> Result<Client, JsValue> {
        let options = AktorWorkerOptions {
            max_outstanding_calls: calls,
            max_outstanding_bytes: bytes,
        };
        let preferences = crate::worker_setup::<Database>("preferences", url, (), options);
        let mut volume_at_open = None;

        let starting = aktor_main(AktorMainSetup {
            start: async |app| -> Result<_, (DatabaseError, String)> {
                let (worker, opened) = app.start(preferences.opened(), ()).await?;
                volume_at_open = opened.volume;

                Ok(worker)
            },
            grace: Duration::from_secs(1),
            on_close: |report: AktorShutdownReport| {
                if report.failed() {
                    crate::panic::log_error(&report.to_string());
                }
            },
        });
        match starting.await {
            Ok(worker) => Ok(Self {
                url: url.into(),
                volume_at_open,
                worker,
            }),
            Err(error) => Err(startup_json(Err(error)).er_report()?.into()),
        }
    }

    pub fn executing(&self) -> bool {
        self.worker.executing()
    }

    pub fn outstanding(&self) -> Result<String, JsValue> {
        Ok(json(&self.worker.outstanding()).er_report()?)
    }

    pub fn abandon(&self, value: String) -> bool {
        let before = self.worker.outstanding().0;
        let call = write(&self.worker, "abandoned".into(), value).into_future();
        assert!(call.now_or_never().is_none());

        self.worker.outstanding().0 > before
    }

    pub async fn hold(&self) {
        hold(&self.worker).await;
    }

    pub fn hold_until_close(&self) {
        drop(until_closing(&self.worker).push());
    }

    pub fn clone_client(&self) -> Client {
        Self {
            worker: self.worker.clone(),
            volume_at_open: self.volume_at_open.clone(),
            url: self.url.clone(),
        }
    }

    pub async fn close_now(&self) -> Result<String, JsValue> {
        let report = self.worker.close_now().await;
        Ok(json(&report.into_result().er_report()).er_report()?)
    }

    pub async fn latest_sequence(&self) -> Result<String, JsValue> {
        Ok(latest_sequence(&self.worker).await.er_report()?)
    }

    pub async fn rejection(&self) -> Result<String, JsValue> {
        Ok(rejection(&self.worker, &self.url).await.er_report()?)
    }

    pub async fn large(&self) -> Result<usize, JsValue> {
        Ok(large(&self.worker).await.er_report()?)
    }

    pub async fn submitted(&self) -> Result<String, JsValue> {
        Ok(submitted(&self.worker).await.er_report()?)
    }

    pub async fn write(&self, key: String, value: String) -> Result<String, JsValue> {
        Ok(json(&write(&self.worker, key, value).await).er_report()?)
    }

    pub async fn read(&self, key: String) -> Result<String, JsValue> {
        Ok(json(&read(&self.worker, key).await).er_report()?)
    }

    pub async fn occupy(&self, millis: u32) -> Result<String, JsValue> {
        Ok(json(&occupy(&self.worker, millis).await).er_report()?)
    }
}

#[derive(Er)]
pub struct LatestSequenceErr {
    pub msg: &'static str,
}
async fn latest_sequence(
    worker: &AktorMain<AktorWorker<Database>>,
) -> ErResult<String, LatestSequenceErr> {
    write(worker, "volume".into(), "0".into())
        .await
        .er("reset volume")?;

    let running = pause(worker, 0).push();
    let (updates, _) = write(worker, "volume".into(), "0.1".into()).latest();
    updates.send("volume".into(), "0.9".into());
    drop(updates);

    let (panel, mut results) = read(worker, "absent".into()).latest();
    let (other, mut other_results) = read(worker, "absent".into()).latest();

    panel.send("absent".into());

    for _ in 0..2000 {
        panel.send("volume".into());
    }

    other.send("absent".into());

    let bounded = worker.outstanding().0;
    running.await;

    let current = results.next().await;
    let independent = other_results.next().await;

    LATEST.with(|sender| *sender.borrow_mut() = Some(panel.clone()));

    let waker = std::task::Waker::from(std::sync::Arc::new(LatestWake));
    let mut next = Box::pin(results.next());

    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    drop(next);

    panel.send("volume".into());
    drop(panel);

    let final_result = results.next().await;
    let ended = results.next().await.is_none();

    json(&(current, independent, final_result, ended, bounded)).er("encode result")
}

#[derive(Er)]
pub struct RejectionErr {
    pub msg: &'static str,
}
async fn rejection(
    worker: &AktorMain<AktorWorker<Database>>,
    url: &str,
) -> ErResult<String, RejectionErr> {
    let (closed, closing) = tokio::sync::oneshot::channel();
    let notified = Rc::new(Cell::new(false));
    let notification = notified.clone();

    let failing = crate::worker_setup::<GroupWorker>(
        "codec failure",
        &url.replace("/worker.js", "/group-worker.js"),
        (),
        crate::options(),
    );
    let group = crate::open_worker(failing, Duration::from_secs(5), move |report| {
        notification.set(true);
        closed.send(report).unwrap();
    })
    .await
    .er("start codec failure group")?;
    let group_worker = group.clone();

    let mut codec = Transport::<u32, BadInput, u32>::request(
        &group_worker,
        aktor::AktorOperation {
            name: pause::NAME,
            caller: core::panic::Location::caller(),
        },
        BadInput("invalid input"),
    );
    assert!((&mut codec).now_or_never().is_none());
    let report = group.wait_until_closed().await;
    let callback = closing.await.er("close notification")?;
    assert_eq!(callback.to_string(), report.to_string());
    assert!(notified.get());
    assert!(codec.now_or_never().is_none());
    assert!(report.failed());
    assert!(report.to_string().contains("invalid input"));

    let mut admitted = Vec::new();
    for _ in 0..4 {
        let mut call = pause(worker, 0).into_future();
        assert!((&mut call).now_or_never().is_none());
        admitted.push(call);
    }

    let encoded = Rc::new(Cell::new(0));
    let dropped = Rc::new(Cell::new(0));
    let mut waiting = <&AktorWorker<Database> as Transport<
        Connection,
        CountInput,
        u32,
        (),
        dispatch::DataCodec,
    >>::request(
        worker,
        AktorOperation {
            name: pause::NAME,
            caller: std::panic::Location::caller(),
        },
        CountInput {
            millis: 0,
            encoded: encoded.clone(),
            dropped: dropped.clone(),
        },
    );
    for _ in 0..2 {
        assert!((&mut waiting).now_or_never().is_none());
    }
    assert_eq!(encoded.get(), 1);
    assert_eq!(dropped.get(), 1);
    for reply in admitted {
        assert_eq!(reply.await, 0);
    }
    assert_eq!(waiting.await, 0);
    assert_eq!(encoded.get(), 1);

    let mut full_bytes = write(worker, "diagnostic-budget".into(), "x".repeat(1024)).into_future();
    assert!((&mut full_bytes).now_or_never().is_none());

    let mut waiting = core::pin::pin!(pause(worker, 0).into_future());
    assert!(waiting.as_mut().now_or_never().is_none());
    assert_eq!(worker.outstanding(), (1, 1024));
    assert_eq!(full_bytes.await.er("diagnostic budget write")?.len(), 1024);
    assert_eq!(waiting.await, 0);
    assert_eq!(worker.outstanding(), (0, 0));

    let healthy = read(worker, "volume".into()).await;

    json(&(report.to_string(), healthy)).er("encode result")
}

#[derive(Er)]
pub struct LargeErr {
    pub msg: &'static str,
}
async fn large(worker: &AktorMain<AktorWorker<Database>>) -> ErResult<usize, LargeErr> {
    let text = "ø".repeat(4 * 1024 * 1024);
    let expected = text.len();

    assert_eq!(
        write(worker, "large".into(), text.clone())
            .await
            .er("write large")?,
        text
    );
    assert_eq!(read(worker, "large".into()).await.er("read large")?, text);
    Ok(expected)
}

#[derive(Er)]
pub struct SubmittedErr {
    pub msg: &'static str,
}
async fn submitted(worker: &AktorMain<AktorWorker<Database>>) -> ErResult<String, SubmittedErr> {
    let (_idle, mut results) = read(worker, "absent".into()).latest();

    assert!(
        matches!(results.next().await, Some(Err((crate::preferences::StorageError::Missing(key), _))) if key == "absent")
    );

    let mut request = pause(worker, 0).into_future();

    let pending = Pin::new(&mut request)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending();

    let (ended, (output, stopped)) =
        futures_util::future::join(async { results.next().await.is_none() }, async {
            let stopping = worker.close_now();
            let output = request.await;

            (output, stopping.await.into_result())
        })
        .await;

    stopped.er("close worker")?;

    json(&(pending, output, ended)).er("encode result")
}
