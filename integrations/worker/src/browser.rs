use crate::{
    group::JsThrown,
    preferences::{read::read, write::write},
};
use aktor::data::{DataError, Reader, Writer};
use aktor::*;
use er::*;
use futures_util::FutureExt;
use rusqlite::{Connection, OptionalExtension};
use sqlite_wasm_vfs::sahpool::{OpfsSAHError, OpfsSAHPoolUtil};
use std::{
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Waker},
};
use wasm_bindgen::prelude::*;
use worker::{Options, Worker};

#[derive(Er)]
pub struct JsonErr;
fn json(value: &impl serde::Serialize) -> ErResult<String, JsonErr> {
    serde_json::to_string(value).er(())
}

pub fn startup<E: 'static>(
    result: Result<(), (AktorStartError<E>, String)>,
    initializer: impl FnOnce(E) -> serde_json::Value,
) -> Result<(), (serde_json::Value, String)> {
    result.map_err(|(error, report)| {
        let reason = match error {
            AktorStartError::Initializer { error, .. } => initializer(error),
            AktorStartError::Failed => serde_json::Value::Null,
        };
        (reason, report)
    })
}

#[aktor]
async fn occupy(_: &Connection, millis: u32) -> u32 {
    let until = js_sys::Date::now() + f64::from(millis);

    while js_sys::Date::now() < until {
        std::hint::spin_loop();
    }

    millis
}

#[aktor]
async fn pause(db: &Connection, millis: u32) -> u32 {
    timer(db, Rc::new(millis)).await
}

#[aktor]
async fn timer(_: &Connection, millis: Rc<u32>) -> u32 {
    gloo_timers::future::TimeoutFuture::new(*millis).await;

    *millis
}

struct CountInput {
    millis: u32,
    encoded: Rc<Cell<usize>>,
    dropped: Rc<Cell<usize>>,
}
impl AktorData for CountInput {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), DataError> {
        self.encoded.set(self.encoded.get() + 1);
        writer.write(&self.millis)
    }

    fn decode_data(reader: &mut Reader<'_>) -> Result<Self, DataError> {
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
    static LATEST: RefCell<Option<read::Sender<worker::LatestSender<(String,)>>>> = const { RefCell::new(None) };
}

struct LatestWake;
// The destructor is what this check needs.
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

#[derive(Er, AktorData)]
pub enum CloseErr {
    Database,
    Storage,
}
fn close_database(db: Connection, pool: &OpfsSAHPoolUtil) -> ErResult<(), CloseErr> {
    let close = match db.close() {
        Ok(()) => Ok(()),
        Err((db, error)) => {
            drop(db);
            Err(er_new!(CloseErr::Database, error))
        }
    };
    let pause = pool.pause().er(CloseErr::storage);
    match (close, pause) {
        (Ok(()), result) => result,
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(pause)) => Err(error.er_add(pause)),
    }
}

#[derive(Er)]
enum OpenErr {
    Busy,
    Storage,
    Database,
    Schema,
}
#[derive(Er)]
struct ReadStorageName {
    thrown: JsThrown,
}

async fn open_database() -> ErResult<(Connection, OpfsSAHPoolUtil, Opened), OpenErr> {
    let pool = sqlite_wasm_vfs::sahpool::install::<sqlite_wasm_rs::WasmOsCallback>(
        &sqlite_wasm_vfs::sahpool::OpfsSAHPoolCfg::default(),
        true,
    )
    .await;
    let pool = match pool {
        Ok(pool) => pool,
        Err(error) => {
            if let OpfsSAHError::Opfs { value, .. } = &error {
                match js_sys::Reflect::get(value, &JsValue::from_str("name")) {
                    Ok(name)
                        if name.as_string().as_deref() == Some("NoModificationAllowedError") =>
                    {
                        er_bail!(OpenErr::Busy, error);
                    }
                    Err(thrown) => {
                        return Err(er_new!(OpenErr::Storage, error).er_add(er_new!(
                            ReadStorageName {
                                thrown: thrown.into()
                            }
                        )));
                    }
                    Ok(_) => {}
                }
            }
            er_bail!(OpenErr::Storage, error);
        }
    };

    let setup = (|| -> ErResult<(Connection, Opened), OpenErr> {
        let db = Connection::open("preferences.sqlite").er(OpenErr::database)?;

        db.execute(
            "CREATE TABLE IF NOT EXISTS preferences(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            [],
        )
        .er(OpenErr::schema)?;

        let volume = db
            .query_row(
                "SELECT value FROM preferences WHERE key = 'volume'",
                [],
                |row| row.get(0),
            )
            .optional()
            .er(OpenErr::database)?;
        Ok((db, Opened { volume }))
    })();
    match setup {
        Ok((db, opened)) => Ok((db, pool, opened)),
        Err(error) => match pool.pause().er(OpenErr::storage) {
            Ok(()) => Err(error),
            Err(pause) => Err(error.er_add(pause)),
        },
    }
}

#[derive(Er, AktorData, serde::Serialize)]
pub enum DatabaseError {
    Busy,
    Open,
}

#[derive(AktorData)]
pub struct Opened {
    volume: Option<String>,
}

pub(super) struct Database;
impl AktorWorkerContract for Database {
    type State = Connection;
    type Role = ();
    type Config = ();
    type Ready = Opened;
    type StartError = DatabaseError;
    type EndError = CloseErr;
}

#[wasm_bindgen]
pub async fn start_worker() -> Result<(), JsValue> {
    worker::serve_setup::<Database>(|()| {
        let pool = Rc::new(RefCell::new(None));
        let opened = pool.clone();
        AktorServe {
            start: AktorStart::Try(async move || {
                let (db, owner, ready) = open_database().await.er_with(|err| match err {
                    OpenErr::Busy => DatabaseError::Busy,
                    OpenErr::Storage | OpenErr::Database | OpenErr::Schema => DatabaseError::Open,
                })?;
                *opened.borrow_mut() = Some(owner);
                Ok::<_, (DatabaseError, String)>(AktorReady { state: db, ready })
            }),
            end: move |db: Connection| close_database(db, &pool.take().unwrap()).er_split(),
            hooks: AktorHooks::NONE,
        }
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn sqlite_listener_check(url: String) -> Result<bool, JsValue> {
    Ok(sqlite_listener(&url).await.er_report()?)
}

#[derive(Er)]
pub struct SqliteListenerErr;
async fn sqlite_listener(url: &str) -> ErResult<bool, SqliteListenerErr> {
    let after = async |_| ();

    let options = crate::options();
    let (actors, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<Database>("preferences", url, (), options),
        grace: std::time::Duration::from_secs(5),
        on_close: after,
    })
    .await
    .er(())?;
    let database = actors.clone();

    let saved = write(&database, "listener-proof".into(), "0.8".into()).await;
    let found = read(&database, "listener-proof".into()).await;
    let missing = read(&database, "listener-missing".into()).await;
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
    worker: AktorStarted<Worker<Database>, aktor::AktorGroup>,
    url: String,
}
#[wasm_bindgen]
impl Client {
    pub async fn open(url: &str) -> Result<Client, JsValue> {
        Self::limited(url, 32, 4 * 1024 * 1024).await
    }

    pub async fn limited(url: &str, capacity: usize, bytes: usize) -> Result<Client, JsValue> {
        let options = Options {
            capacity,
            max_outstanding_bytes: bytes,
        };
        let starting = aktor_start(AktorSetup {
            actors: crate::worker_setup::<Database>("preferences", url, (), options),
            grace: std::time::Duration::from_secs(1),
            on_close: |report: AktorShutdownReport| {
                if report.failed() {
                    crate::panic::log_error(&report.to_string());
                }
            },
        });
        match starting.await {
            Ok((started, opened)) => Ok(Self {
                url: url.into(),
                volume_at_open: opened.volume,
                worker: started,
            }),
            Err(error) => {
                let setup = startup(Err(error), |error| serde_json::json!(error));

                // The page parses this JSON to see the typed setup error
                Err(json(&setup).er_report()?.into())
            }
        }
    }

    pub fn executing(&self) -> bool {
        self.worker.executing()
    }

    pub fn outstanding(&self) -> Result<String, JsValue> {
        Ok(json(&self.worker.outstanding()).er_report()?)
    }

    pub fn abandon(&self, value: String) -> bool {
        write(&self.worker, "abandoned".into(), value)
            .send()
            .now_or_never()
            .map(drop)
            .is_some()
    }

    pub async fn queue_pause(&self, millis: u32) {
        drop(pause(&self.worker, millis).send().await);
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

    pub async fn reservation(&self) -> Result<String, JsValue> {
        Ok(reservation(&self.worker).await.er_report()?)
    }

    pub async fn rejection(&self) -> Result<String, JsValue> {
        Ok(rejection(&self.worker, &self.url).await.er_report()?)
    }

    pub async fn large(&self) -> Result<usize, JsValue> {
        Ok(large(&self.worker).await.er_report()?)
    }

    pub async fn timed_pause(&self, millis: u32, timeout: u32) -> Result<String, JsValue> {
        let result = pause(&self.worker, millis)
            .timeout(core::time::Duration::from_millis(u64::from(timeout)))
            .await
            .map_err(|error| error.duration.as_millis() as u64);

        Ok(json(&result).er_report()?)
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

    pub async fn pause(&self, millis: u32) -> Result<String, JsValue> {
        Ok(json(&pause(&self.worker, millis).await).er_report()?)
    }
}

#[derive(Er)]
pub enum LatestSequenceErr {
    #[er(default)]
    Failed(&'static str),
    OutstandingGrew {
        before: usize,
        bounded: usize,
    },
    CancellationLeft {
        saved: String,
    },
}
async fn latest_sequence(
    worker: &AktorStarted<Worker<Database>>,
) -> ErResult<String, LatestSequenceErr> {
    let running = pause(worker, 150).send().await;
    let writing = write(worker, "volume".into(), "0.9".into()).send().await;
    let (panel, mut results) = read(worker, "absent".into()).latest();
    let (other, mut other_results) = read(worker, "absent".into()).latest();

    panel.send("absent".into());

    for _ in 0..2000 {
        panel.send("volume".into());
    }

    other.send("absent".into());

    let before = worker.outstanding().0;

    for _ in 0..20_000 {
        let (sender, results) = read(worker, "absent".into()).latest();
        drop(results);
        drop(sender);
    }

    let bounded = worker.outstanding().0;
    if bounded != before {
        er_bail!(LatestSequenceErr::outstanding_grew(before, bounded));
    }

    running.await;
    writing.await.er("write volume")?;

    let current = results.next().await;
    let independent = other_results.next().await;

    let (cancelled, cancelled_results) =
        write(worker, "latest-cancelled".into(), "first".into()).latest();
    cancelled.send("latest-cancelled".into(), "pending".into());
    drop(cancelled_results);
    cancelled.send("latest-cancelled".into(), "closed".into());

    let saved = read(worker, "latest-cancelled".into())
        .await
        .er("read cancelled write")?;
    if saved != "first" {
        er_bail!(LatestSequenceErr::cancellation_left(saved));
    }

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
pub struct ReservationErr {
    pub msg: &'static str,
}
async fn reservation(worker: &AktorStarted<Worker<Database>>) -> ErResult<String, ReservationErr> {
    let running = pause(worker, 150).send().await;
    let writing = write(worker, "oversized".into(), "x".repeat(4096)).send();
    let (reply, ()) = futures_util::future::join(writing, async {
        running.await;
    })
    .await;
    let counted = worker.outstanding();
    let timed = write(worker, "other".into(), "y".repeat(4096))
        .timeout(core::time::Duration::from_millis(5))
        .await;
    let timed_out = timed.is_err();
    reply.await.er("oversized write")?;

    json(&(counted, timed_out)).er("encode result")
}

#[derive(Er)]
pub struct RejectionErr {
    pub msg: &'static str,
}
async fn rejection(
    worker: &AktorStarted<Worker<Database>>,
    url: &str,
) -> ErResult<String, RejectionErr> {
    let (closed, closing) = tokio::sync::oneshot::channel();
    let notified = Rc::new(Cell::new(false));
    let notification = notified.clone();

    let (group, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: crate::worker_setup::<crate::group::GroupWorker>(
            "codec failure",
            &url.replace("/worker.js", "/group-worker.js"),
            (),
            crate::options(),
        ),
        grace: std::time::Duration::from_secs(5),
        on_close: move |report| {
            notification.set(true);
            closed.send(report).unwrap();
        },
    })
    .await
    .er("start codec failure group")?;
    let group_worker = group.clone();

    let mut codec = Transport::<u32, crate::group::BadInput, u32>::request(
        &group_worker,
        aktor::operation::Operation {
            name: pause::NAME,
            caller: core::panic::Location::caller(),
        },
        crate::group::BadInput("invalid input"),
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
        admitted.push(pause(worker, 0).send().await);
    }
    use aktor::{dispatch::Transport, operation::Operation};
    let encoded = Rc::new(Cell::new(0));
    let dropped = Rc::new(Cell::new(0));
    let mut waiting = <&Worker<Database> as Transport<
        Connection,
        CountInput,
        u32,
        (),
        dispatch::DataCodec,
    >>::request(
        worker,
        Operation {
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
    assert_eq!(waiting.send().await.await, 0);
    assert_eq!(encoded.get(), 1);

    let full_bytes = write(worker, "diagnostic-budget".into(), "x".repeat(1024))
        .send()
        .await;
    let mut waiting = pause(worker, 0).into_future();
    assert!((&mut waiting).now_or_never().is_none());
    assert_eq!(worker.outstanding(), (1, 1024));
    assert_eq!(full_bytes.await.er("diagnostic budget write")?.len(), 1024);
    assert_eq!(waiting.send().await.await, 0);
    assert_eq!(worker.outstanding(), (0, 0));

    let healthy = read(worker, "volume".into()).await;

    json(&(report.to_string(), healthy)).er("encode result")
}

#[derive(Er)]
pub struct LargeErr {
    pub msg: &'static str,
}
async fn large(worker: &AktorStarted<Worker<Database>>) -> ErResult<usize, LargeErr> {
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
async fn submitted(worker: &AktorStarted<Worker<Database>>) -> ErResult<String, SubmittedErr> {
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

            let reply = request.send().await;
            let output = reply.await;

            (output, stopping.await.into_result())
        })
        .await;

    stopped.er("close worker")?;

    json(&(pending, output, ended)).er("encode result")
}
