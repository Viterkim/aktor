use super::*;
use aktor::{AktorServe, worker};

#[wasm_bindgen(inline_js = r#"
export function crash_initializer() {
    setTimeout(() => { throw new Error('entered worker initializer'); }, 0);
}

export function gate() {
    return globalThis.aktorGate;
}

export function fail_gate() {
    return new Promise(() => {
        globalThis.aktorGate.then(() => {
            setTimeout(() => { throw new Error('secondary worker sentinel'); }, 0);
        });
    });
}

export function cleanup_gate() {
    return globalThis.aktorCleanupGate ? globalThis.aktorGate : Promise.resolve();
}

export function note_cleanup() {
    if (globalThis.aktorCleanupGate !== undefined) postMessage({ lifecycleEvent: 'cleanup' });
}

export function note_init_drop() {
    postMessage({ lifecycleEvent: 'init_drop' });
}

export function note_configured() {
    postMessage({ lifecycleEvent: 'configured' });
}

export function break_worker_posts(count) {
    const post = globalThis.postMessage;
    let attempts = 0;
    globalThis.postMessage = function() {
        attempts++;
        if (attempts === count) globalThis.postMessage = post;
        throw new Error('cleanup notification failed at post ' + attempts);
    };
}
"#)]
extern "C" {
    fn crash_initializer();
    pub fn gate() -> js_sys::Promise;
    pub fn fail_gate() -> js_sys::Promise;
    fn cleanup_gate() -> js_sys::Promise;
    fn note_cleanup();
    fn note_init_drop();
    pub fn note_configured();
    pub fn break_worker_posts(count: u32);
}

struct PendingInit;

impl Drop for PendingInit {
    fn drop(&mut self) {
        note_init_drop();
    }
}

#[wasm_bindgen]
pub async fn start_unready_worker() -> Result<(), JsValue> {
    worker::serve_setup::<GatedWorker>(|state| {
        let start = async move || {
            let _pending = PendingInit;
            note_configured();
            wasm_bindgen_futures::JsFuture::from(gate()).await.unwrap();
            Ok::<_, (CleanupData, String)>(state)
        };
        AktorServe {
            start: aktor::AktorStart::Try(start),
            end: (),
        }
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_group_worker(
    fail_cleanup: bool,
    wrong_data: bool,
    fail_data: bool,
) -> Result<(), JsValue> {
    Ok(group_worker(fail_cleanup, wrong_data, fail_data)
        .await
        .er_report()?)
}

#[derive(Er)]
pub struct GroupWorkerErr {
    pub fail_cleanup: bool,
    pub wrong_data: bool,
    pub fail_data: bool,
}
async fn group_worker(
    fail_cleanup: bool,
    wrong_data: bool,
    fail_data: bool,
) -> ErResult<(), GroupWorkerErr> {
    let served = if fail_data {
        worker::serve_setup::<BrokenWorker>(|()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async |_| Err((BrokenData, String::from("backup folder is read only"))),
        })
        .await
    } else if wrong_data {
        worker::serve_setup::<WrongDataWorker>(|()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async |_| {
                Err((
                    String::from("unexpected data type"),
                    String::from("backup folder is read only"),
                ))
            },
        })
        .await
    } else {
        worker::serve_setup::<GroupWorker>(|()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: async move |_| {
                note_cleanup();
                wasm_bindgen_futures::JsFuture::from(cleanup_gate())
                    .await
                    .unwrap();
                if fail_cleanup {
                    Err((
                        CleanupData {
                            code: 17,
                            option: Some(None),
                        },
                        String::from("Flush settings\n  backup folder is read only"),
                    ))
                } else {
                    Ok(())
                }
            },
        })
        .await
    };

    if let Err(report) = served {
        er_bail!(
            GroupWorkerErr::new(fail_cleanup, wrong_data, fail_data).er_save("report", report)
        );
    }

    Ok(())
}

#[wasm_bindgen]
pub async fn start_role_worker() -> Result<(), JsValue> {
    worker::serve_setup::<RoleWorker>(|()| AktorServe {
        start: aktor::AktorStart::Ready(async || 17u32),
        end: (),
    })
    .await?;

    Ok(())
}

struct Empty;
struct Signature;

#[aktor::aktor(role = Signature, name = "signature")]
async fn signature(_: &u32, _: u64) -> u32 {
    17
}

impl AktorWorkerContract for Empty {
    type State = u32;
    type Role = Empty;
    type Config = ();
    type Ready = ();
    type StartError = ();
}

impl AktorWorkerContract for Signature {
    type State = u32;
    type Role = Signature;
    type Config = ();
    type Ready = ();
    type StartError = ();
}

#[wasm_bindgen]
pub async fn start_registration_worker(signature: bool) -> Result<(), JsValue> {
    async fn serve<
        C: AktorWorkerContract<State = u32, Role = R, Ready = (), Config = (), StartError = ()>,
        R,
    >() -> Result<(), String> {
        worker::serve_setup::<C>(|()| AktorServe {
            start: aktor::AktorStart::Ready(async || 0u32),
            end: (),
        })
        .await
    }
    let result = if signature {
        serve::<Signature, _>().await
    } else {
        serve::<Empty, _>().await
    };
    result?;

    Ok(())
}

#[wasm_bindgen]
pub async fn typed_setup_failed() -> Result<(), JsValue> {
    worker::serve_setup::<GroupWorker>(|()| AktorServe {
        start: aktor::AktorStart::Try(async || {
            Err::<u32, _>((
                CleanupData {
                    code: 23,
                    option: Some(None),
                },
                String::from("could not open storage"),
            ))
        }),
        end: (),
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_group_setup_worker(mode: String) -> Result<(), JsValue> {
    let mut hooks = aktor::AktorHooks::NONE;
    if mode == "interval" {
        hooks.intervals.push(aktor::AktorInterval::new(
            Duration::ZERO,
            async |_: &mut u32| {},
        ));
    }
    worker::serve_setup::<GroupWorker>(move |()| {
        AktorServe {
            start: aktor::AktorStart::Try(async move || {
                if mode == "crash" {
                    crash_initializer();
                    core::future::pending::<()>().await;
                }
                if mode == "typed_error" {
                    return Err((
                        CleanupData {
                            code: 42,
                            option: Some(None),
                        },
                        String::from("wrong storage key"),
                    ));
                }
                Ok::<u32, (CleanupData, String)>(0_u32)
            }),
            end: (),
        }
        .hooks(hooks)
    })
    .await?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_raw_unready_worker() -> Result<(), JsValue> {
    Ok(raw_unready_worker().await.er_report()?)
}

#[derive(Er)]
pub enum RawUnreadyErr {
    Gate(JsThrown),
    Serve,
}
async fn raw_unready_worker() -> ErResult<(), RawUnreadyErr> {
    note_configured();
    wasm_bindgen_futures::JsFuture::from(gate())
        .await
        .er_val(|thrown| RawUnreadyErr::Gate(thrown.into()))?;

    group_worker(false, false, false)
        .await
        .er(|| RawUnreadyErr::Serve)?;
    Ok(())
}
