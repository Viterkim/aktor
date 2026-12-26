use super::*;
use crate::remote::server::note_configured;
use aktor::{AktorServe, aktor_serve};
use std::panic::AssertUnwindSafe;

#[wasm_bindgen(inline_js = r#"
let hang;
const hanging = new Promise(resolve => { hang = resolve; });

export function hangs() {
    hang();
}

export function until_hanging() {
    return hanging;
}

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

export function close_itself() {
    self.close();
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
    pub fn hangs();
    pub fn until_hanging() -> js_sys::Promise;
    fn crash_initializer();
    pub fn gate() -> js_sys::Promise;
    pub fn fail_gate() -> js_sys::Promise;
    fn cleanup_gate() -> js_sys::Promise;
    fn note_cleanup();
    fn note_init_drop();
    pub fn close_itself();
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
    aktor_serve::<GatedWorker>(AktorServe {
        start: async |_: u32| {
            let _pending = PendingInit;
            note_configured();
            wasm_bindgen_futures::JsFuture::from(gate()).await.unwrap();

            Ok::<_, (CleanupData, String)>(GatedWorker)
        },
        end: (),
    })
    .await
    .er_report()?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_group_worker(fail_cleanup: bool, fail_data: bool) -> Result<(), JsValue> {
    Ok(group_worker(fail_cleanup, fail_data).await.er_report()?)
}

#[derive(Er)]
pub struct GroupWorkerErr {
    pub fail_cleanup: bool,
    pub fail_data: bool,
}
async fn group_worker(fail_cleanup: bool, fail_data: bool) -> ErResult<(), GroupWorkerErr> {
    let served = if fail_data {
        aktor_serve::<BrokenWorker>(AktorServe {
            start: async || Ok::<_, (BrokenData, String)>(BrokenWorker),
            end: async |_| Err((BrokenData, String::from("backup folder is read only"))),
        })
        .await
    } else {
        aktor_serve::<GroupWorker>(AktorServe {
            start: async || Ok::<_, (CleanupData, String)>(GroupWorker),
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

    served.er((fail_cleanup, fail_data))
}

#[wasm_bindgen]
pub async fn start_role_worker() -> Result<(), JsValue> {
    aktor_serve::<RoleWorker>(AktorRole {
        role: Other,
        actor: AktorServe {
            start: async || RoleWorker(17),
            end: (),
        },
    })
    .await
    .er_report()?;

    Ok(())
}

struct Empty;
impl AktorWebWorkerContract for Empty {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<()>;
}

struct Signature;
impl AktorWebWorkerContract for Signature {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<()>;
}

struct Unserved;
impl AktorWebWorkerContract for Unserved {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<()>;

    const SERVED: bool = false;
}

#[aktor::aktor(name = "signature")]
async fn signature(_: &Signature, _: u64) -> u32 {
    17
}

#[wasm_bindgen]
pub async fn start_registration_worker(state: String) -> Result<(), JsValue> {
    async fn serve<S>(state: S) -> Result<(), String>
    where
        S: AktorWebWorkerContract<Config = (), Start = AktorWebWorkerStart::Try<()>>,
    {
        aktor_serve::<S>(AktorServe {
            start: async move || Ok::<_, ((), String)>(state),
            end: (),
        })
        .await
        .er_report()
    }

    match state.as_str() {
        "?signature" => serve(Signature).await?,
        "?unserved" => serve(Unserved).await?,
        _ => serve(Empty).await?,
    }

    Ok(())
}

#[wasm_bindgen]
pub async fn typed_setup_failed() -> Result<(), JsValue> {
    aktor_serve::<GroupWorker>(AktorServe {
        start: async || {
            Err((
                CleanupData {
                    code: 23,
                    option: Some(None),
                },
                String::from("could not open storage"),
            ))
        },
        end: (),
    })
    .await
    .er_report()?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_group_setup_worker(mode: String) -> Result<(), JsValue> {
    AssertUnwindSafe(group_setup_worker(mode)).await
}

async fn group_setup_worker(mode: String) -> Result<(), JsValue> {
    let mut intervals = Vec::new();
    if mode == "interval" {
        intervals.push(aktor::AktorInterval::new(
            Duration::ZERO,
            async |_: &mut GroupWorker| {},
        ));
    }

    let hook_panics = mode == "panic_hook";
    let ending = mode.clone();
    aktor_serve::<GroupWorker>(
        AktorServe {
            start: async move || {
                if mode == "crash" {
                    crash_initializer();
                    core::future::pending::<()>().await;
                }

                if mode == "panic_start" {
                    panic!("panicked in start");
                }

                if mode == "panic_start_stop" {
                    let stopping = aktor::aktor_stopping();
                    core::mem::forget(stopping.on_stop(|| panic!("panicked in on_stop")));

                    return Err((
                        CleanupData {
                            code: 42,
                            option: Some(None),
                        },
                        String::from("wrong storage key"),
                    ));
                }

                Ok(GroupWorker)
            },
            end: async move |_: GroupWorker| match ending.as_str() {
                "end" => wasm_bindgen::throw_str("thrown inside end"),
                "panic_end" => panic!("panicked in end"),
                "panic_call" | "panic_hook" | "panic_stop" | "panic_late_stop" | "close_itself" => {
                    Err((
                        CleanupData {
                            code: 1,
                            option: None,
                        },
                        String::from("end ran anyway"),
                    ))
                }
                _ => Ok(()),
            },
        }
        .hooks(aktor::AktorHooks {
            intervals,
            before_each: Some(Box::new(
                move |_: &mut GroupWorker, _: aktor::AktorOperation| {
                    if hook_panics {
                        panic!("panicked in the hook");
                    }
                },
            )),
            ..aktor::AktorHooks::NONE
        }),
    )
    .await
    .er_report()?;

    Ok(())
}

#[wasm_bindgen]
pub async fn start_raw_unready_worker() -> Result<(), JsValue> {
    Ok(AssertUnwindSafe(raw_unready_worker()).await.er_report()?)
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
        .er_val(RawUnreadyErr::gate)?;

    group_worker(false, false).await.er(RawUnreadyErr::serve)?;
    Ok(())
}
