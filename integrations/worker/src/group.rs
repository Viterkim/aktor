#[cfg(feature = "page")]
pub mod page;
#[cfg(feature = "worker")]
pub mod server;

use aktor::{
    AktorRole, AktorWebWorkerContract, AktorWebWorkerStart, Pak,
    pakke::{Encode, PakError, Reader, Writer},
};
use er::*;
use std::{cell::Cell, convert::Infallible, time::Duration};
use wasm_bindgen::prelude::*;
#[cfg(feature = "worker")]
use wasm_bindgen_futures::{JsFuture, spawn_local};

#[derive(ErFormat)]
pub struct JsThrown {
    pub message: Option<String>,
}
impl From<JsValue> for JsThrown {
    fn from(thrown: JsValue) -> Self {
        let message = match thrown.dyn_into::<js_sys::Error>() {
            Ok(error) => Some(error.to_string().into()),
            Err(thrown) => thrown.as_string(),
        };

        Self { message }
    }
}

thread_local! {
    static REJECTED_DECODES: Cell<usize> = const { Cell::new(0) };
}

#[derive(Clone, PartialEq, Eq, Pak, Er)]
struct InvalidMode(u32);

#[aktor::aktor(worker)]
async fn operation(_: &GroupWorker, mode: u32) -> Result<u32, InvalidMode> {
    match mode {
        0 => Err(InvalidMode(0)),
        1 => panic!("group worker died"),
        2 => {
            server::mark_blocked();
            core::future::pending().await
        }
        3 => {
            aktor::aktor_stopping().stopped().await;
            panic!("crashed during shutdown");
        }
        4 | 5 => {
            JsFuture::from(server::gate()).await.unwrap();

            if mode == 5 {
                panic!("gated worker crashed");
            }

            Ok(mode)
        }
        9 => panic!("unadmitted request executed"),
        10 => {
            JsFuture::from(server::fail_gate()).await.unwrap();
            Ok(mode)
        }
        11 => {
            spawn_local(async {
                JsFuture::from(server::wait_for_blocked_call())
                    .await
                    .unwrap();
                panic!("job crashed after the answer")
            });
            Ok(mode)
        }
        12 => wasm_bindgen::throw_str("thrown inside the call"),
        13 => {
            server::break_worker_posts(2);
            Ok(mode)
        }
        14 => {
            let stopping = aktor::aktor_stopping();
            let _early = stopping.on_stop(|| panic!("panicked in on_stop"));
            stopping.stopped().await;
            Ok(mode)
        }
        15 => {
            let stopping = aktor::aktor_stopping();
            stopping.stopped().await;
            let _late = stopping.on_stop(|| panic!("panicked in on_stop"));
            Ok(mode)
        }
        16 => {
            server::close_itself();
            Ok(mode)
        }
        _ => Ok(mode),
    }
}

#[aktor::aktor(worker)]
async fn stranded(_: &GroupWorker, url: String, break_post: bool) -> u32 {
    let role_app = open_role("role-app", &url, Duration::from_secs(1))
        .await
        .unwrap();
    role_app.close_now().await.unwrap();

    if break_post {
        server::break_worker_posts(1);
    }
    other_operation(&*role_app).await
}

#[derive(Debug, Clone, PartialEq, Pak)]
enum Choice {
    Text { text: String },
    Number(u64),
}

#[derive(Debug, Clone, PartialEq, Pak)]
struct Portable {
    options: Vec<Option<Option<u8>>>,
    map: std::collections::BTreeMap<(u32, String), u128>,
    choice: Vec<Choice>,
    limits: (i128, u128),
    invalid: Option<RejectedInput>,
}

#[derive(Debug, Clone, PartialEq)]
struct RejectedInput;

#[derive(Er)]
struct ReadInputErr;

impl Encode for RejectedInput {
    type Bytes = Vec<u8>;

    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Ok(())
    }
}
impl Pak for RejectedInput {
    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        Err(er_new!(ReadInputErr, "input refused").er_split().into())
    }
}

struct RejectedOutput;
impl Encode for RejectedOutput {
    type Bytes = Vec<u8>;

    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Ok(())
    }
}
impl Pak for RejectedOutput {
    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        REJECTED_DECODES.with(|count| count.set(count.get() + 1));
        Err(PakError::new("output refused"))
    }
}

#[aktor::aktor(worker)]
async fn bad_output(_: &GroupWorker) -> RejectedOutput {
    RejectedOutput
}

#[derive(Er)]
struct BrokenData;
impl Encode for BrokenData {
    type Bytes = Vec<u8>;

    fn encode_data(&self, _: &mut Writer) -> Result<(), PakError> {
        Err(PakError::new("cleanup data refused"))
    }
}
impl Pak for BrokenData {
    fn decode_data(_: &mut Reader<'_>) -> Result<Self, PakError> {
        Ok(Self)
    }
}

#[aktor::aktor(worker)]
async fn roundtrip(_: &GroupWorker, value: Portable) -> Portable {
    value
}

#[derive(deser::Serialize, Er, PartialEq, aktor::Pak)]
pub(super) struct CleanupData {
    code: u32,
    option: Option<Option<u8>>,
}

struct Other;

#[aktor::aktor(worker, role = Other)]
async fn other_operation(state: &RoleWorker) -> u32 {
    state.0
}

#[aktor::aktor(worker)]
struct GatedWorker;
impl AktorWebWorkerContract for GatedWorker {
    type Config = u32;
    type Start = AktorWebWorkerStart::Try<CleanupData>;
}

#[aktor::aktor(worker)]
struct RoleWorker(u32);
impl AktorWebWorkerContract for RoleWorker {
    type Config = ();
    type Start = AktorWebWorkerStart::Ready;
}

#[aktor::aktor(worker)]
struct BrokenWorker;
impl AktorWebWorkerContract for BrokenWorker {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<BrokenData>;
}

#[aktor::aktor(worker)]
pub(super) struct GroupWorker;
impl AktorWebWorkerContract for GroupWorker {
    type Config = ();
    type Start = AktorWebWorkerStart::Try<CleanupData>;
}

fn role_setup(name: &str, program: &str) -> AktorRole<aktor::AktorWebWorkerNew<RoleWorker>, Other> {
    AktorRole {
        role: Other,
        actor: crate::worker_setup(name, program, ()),
    }
}

async fn open_role(
    name: &str,
    url: &str,
    grace: Duration,
) -> Result<
    aktor::AktorMain<aktor::AktorWebWorker<RoleWorker, Other>>,
    (aktor::AktorStartError<Infallible>, String),
> {
    let role = role_setup(name, url);
    aktor::aktor_main(aktor::AktorMainSetup {
        start: async |app| app.start(role, ()).await,
        grace: aktor::AktorLimit::For(grace),
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        process: aktor::AktorProcess::KeepRunning,
    })
    .await
}
