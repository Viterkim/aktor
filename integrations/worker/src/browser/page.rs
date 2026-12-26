use super::*;
use crate::preferences::{Database, OpenConfig, OpenError, StorageError, read::read, write::write};
use aktor::{
    dispatch::Transport,
    pakke::{Encode, PakError, Reader, Writer},
};
use futures_util::FutureExt;
use std::{
    cell::{Cell, RefCell},
    future::Future,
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
        Err((AktorStartError::Failed(error), report)) => Err((Some(error), report)),
        Err((
            AktorStartError::NeverRan | AktorStartError::Crashed | AktorStartError::Stopped,
            report,
        )) => Err((None, report)),
    };

    json(&setup)
}

struct CountInput {
    millis: u32,
    encoded: Rc<Cell<usize>>,
    dropped: Rc<Cell<usize>>,
}
impl Encode for CountInput {
    fn encode_data(&self, writer: &mut Writer) -> Result<(), PakError> {
        self.encoded.set(self.encoded.get() + 1);
        writer.write(&self.millis)
    }
}
impl Pak for CountInput {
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
    static LATEST: RefCell<Option<aktor::AktorLatestOf<read, worker::AktorWebWorkerLatestSender<(String,)>>>> = const { RefCell::new(None) };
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
pub struct Client {
    #[wasm_bindgen(readonly, getter_with_clone)]
    pub volume_at_open: Option<String>,
    worker: AktorMain<Database>,
}
#[wasm_bindgen]
impl Client {
    pub async fn open(url: &str) -> Result<Client, JsValue> {
        Self::limited(url, 32).await
    }

    pub async fn limited(url: &str, capacity: usize) -> Result<Client, JsValue> {
        let config = OpenConfig {
            file: "preferences.sqlite".into(),
        };
        let database = crate::worker_setup::<Store>("preferences", url, config).capacity(capacity);
        let mut volume_at_open = None;

        let starting = aktor_main(AktorMainSetup {
            start: async |app| -> Result<_, (OpenError, String)> {
                let (worker, opened) = app.start(database, ()).await?;
                volume_at_open = opened.volume;

                Ok(worker)
            },
            grace: Duration::from_secs(5),
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|closed| {
                if let Err((_, report)) = closed {
                    crate::panic::log_error(&report);
                }
            }),
            process: AktorProcess::KeepRunning,
        });

        match starting.await {
            Ok(worker) => Ok(Self {
                volume_at_open,
                worker,
            }),
            Err(error) => Err(startup_json(Err(error)).er_report()?.into()),
        }
    }

    pub fn executing(&self) -> bool {
        self.worker.executing()
    }

    pub fn outstanding(&self) -> usize {
        self.worker.outstanding()
    }

    pub fn abandon(&self, value: String) -> bool {
        let before = self.worker.outstanding();
        let mut call = write(&self.worker, "abandoned".into(), value).into_future();
        assert!((&mut call).now_or_never().is_none());

        self.worker.outstanding() > before
    }

    pub fn leave(&self, value: String) -> bool {
        let before = self.worker.outstanding();
        drop(write(&self.worker, "abandoned".into(), value).push());

        self.worker.outstanding() > before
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
        }
    }

    pub async fn close_now(&self) -> Result<String, JsValue> {
        let closed = self.worker.close_now().await;
        Ok(json(&closed.er_report()).er_report()?)
    }

    pub async fn latest_sequence(&self) -> Result<String, JsValue> {
        Ok(latest_sequence(&self.worker).await.er_report()?)
    }

    pub async fn waiting(&self) -> Result<String, JsValue> {
        Ok(waiting(&self.worker).await.er_report()?)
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
}

#[derive(Er)]
pub struct LatestSequenceErr {
    pub msg: &'static str,
}
async fn latest_sequence(worker: &AktorMain<Database>) -> ErResult<String, LatestSequenceErr> {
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

    let bounded = worker.outstanding();
    running.await;

    let current = results.next().await;
    let independent = other_results.next().await;

    LATEST.with(|sender| *sender.borrow_mut() = Some(panel.clone()));

    let waker = Waker::from(std::sync::Arc::new(LatestWake));
    let mut next = Box::pin(results.next());

    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(waker);
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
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
pub struct WaitingErr {
    pub msg: &'static str,
}
async fn waiting(worker: &AktorMain<Database>) -> ErResult<String, WaitingErr> {
    let mut admitted = Vec::new();
    for _ in 0..4 {
        let mut call = pause(worker, 0).into_future();
        assert!((&mut call).now_or_never().is_none());
        admitted.push(call);
    }

    let encoded = Rc::new(Cell::new(0));
    let dropped = Rc::new(Cell::new(0));
    let mut waiting = Transport::<Store, CountInput, u32>::request(
        &**worker,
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

    assert_eq!(worker.outstanding(), 0);

    json(&read(worker, "volume".into()).await).er("encode result")
}

#[derive(Er)]
pub struct SubmittedErr {
    pub msg: &'static str,
}
async fn submitted(worker: &AktorMain<Database>) -> ErResult<String, SubmittedErr> {
    let (_idle, mut results) = read(worker, "absent".into()).latest();

    assert!(
        matches!(results.next().await, Some(Err((StorageError::Missing(key), _))) if key == "absent")
    );

    let mut request = pause(worker, 0).into_future();

    let pending = (&mut request).now_or_never().is_none();

    let (ended, (output, stopped)) =
        futures_util::future::join(async { results.next().await.is_none() }, async {
            let stopping = worker.close_now();
            let output = request.await;

            (output, stopping.await)
        })
        .await;

    stopped.er("close worker")?;

    json(&(pending, output, ended)).er("encode result")
}
