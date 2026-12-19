#[cfg(feature = "page")]
pub mod page;
#[cfg(feature = "worker")]
pub mod server;

use super::options;
use aktor::{
    AktorData, AktorWorkerContract,
    data::{DataError, Reader, Writer},
};
use er::*;
use std::{cell::Cell, time::Duration};
use wasm_bindgen::prelude::*;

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

#[derive(Clone, PartialEq, Eq, AktorData, Er)]
struct InvalidMode(u32);

#[aktor::aktor(worker, latest)]
async fn operation(_: &u32, mode: u32) -> Result<u32, InvalidMode> {
    match mode {
        0 => Err(InvalidMode(0)),
        1 => panic!("group worker died"),
        2 => core::future::pending().await,
        3 => {
            aktor::aktor_stopping().stopped().await;
            panic!("crashed during shutdown");
        }
        4 | 5 => {
            wasm_bindgen_futures::JsFuture::from(server::gate())
                .await
                .unwrap();

            if mode == 5 {
                panic!("gated worker crashed");
            }

            Ok(mode)
        }
        9 => panic!("unadmitted request executed"),
        10 => {
            wasm_bindgen_futures::JsFuture::from(server::fail_gate())
                .await
                .unwrap();
            Ok(mode)
        }
        _ => Ok(mode),
    }
}

#[aktor::aktor(worker, latest)]
async fn stranded(_: &u32, url: String, break_post: bool) -> u32 {
    let (role_app, _) = aktor::aktor_start(aktor::AktorSetup {
        actors: group_setup::<RoleWorker>("role-app", &url),
        on_close: |_| {},
        grace: Duration::from_secs(1),
    })
    .await
    .unwrap();
    role_app.close_now().await.into_result().unwrap();

    if break_post {
        server::break_worker_posts(1);
    }
    other_operation(&*role_app).await
}

#[derive(Debug, Clone, PartialEq, AktorData)]
enum Choice {
    Text { text: String },
    Number(u64),
}

#[derive(Debug, Clone, PartialEq, AktorData)]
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

impl AktorData for RejectedInput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Ok(())
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Err(er_new!(ReadInputErr, "input refused").er_split().into())
    }
}

struct RejectedOutput;
impl AktorData for RejectedOutput {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Ok(())
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        REJECTED_DECODES.with(|count| count.set(count.get() + 1));
        Err(DataError::new("output refused"))
    }
}

#[aktor::aktor(worker)]
async fn bad_output(_: &u32) -> RejectedOutput {
    RejectedOutput
}

#[derive(Debug)]
struct BrokenData;
impl AktorData for BrokenData {
    fn encode_data(&self, _: &mut Writer) -> Result<(), DataError> {
        Err(DataError::new("cleanup data refused"))
    }

    fn decode_data(_: &mut Reader<'_>) -> Result<Self, DataError> {
        Ok(Self)
    }
}

#[aktor::aktor(worker)]
async fn roundtrip(_: &u32, value: Portable) -> Portable {
    value
}

#[derive(deser::Serialize, Debug, PartialEq, aktor::AktorData)]
pub(super) struct CleanupData {
    code: u32,
    option: Option<Option<u8>>,
}

struct Other;

#[aktor::aktor(worker, role = Other)]
async fn other_operation(state: &u32) -> u32 {
    *state
}

struct GatedWorker;
impl AktorWorkerContract for GatedWorker {
    type State = u32;
    type Role = ();
    type Config = u32;
    type Ready = ();
    type StartError = CleanupData;
}

struct RoleWorker;
impl AktorWorkerContract for RoleWorker {
    type State = u32;
    type Role = Other;
    type Config = ();
    type Ready = ();
    type StartError = ();
}

struct BrokenWorker;
impl AktorWorkerContract for BrokenWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = BrokenData;
}

struct WrongDataWorker;
impl AktorWorkerContract for WrongDataWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = String;
}

pub(super) struct GroupWorker;
impl AktorWorkerContract for GroupWorker {
    type State = u32;
    type Role = ();
    type Config = ();
    type Ready = ();
    type StartError = CleanupData;
}

fn group_setup<C>(name: &str, program: &str) -> aktor::AktorWorkerNew<C>
where
    C: AktorWorkerContract<Config = ()>,
{
    crate::worker_setup::<C>(name, program, (), options())
}
