use super::{
    browser::{Echo, Gloo, Yew},
    round::round,
    *,
};
use er::*;
use gloo_worker::Spawnable as _;
use js_sys::Uint8Array;
use leptos_workers::executors::PoolExecutor;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use yew_agent::Spawnable as _;

#[leptos_workers::worker(Leptos)]
pub async fn leptos(value: Payload) -> Payload {
    value
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Transfer {
    #[serde(with = "leptos_workers::transferable")]
    bytes: Uint8Array,
}

#[leptos_workers::worker(Transferable)]
pub async fn transfer(value: Transfer) -> Transfer {
    let bytes = value.bytes.to_vec();

    Transfer {
        bytes: Uint8Array::from(bytes.as_slice()),
    }
}

#[wasm_bindgen]
pub struct Workers {
    aktor: AktorMain<AktorWorker<Echo>>,
    gloo: gloo_worker::oneshot::OneshotBridge<Gloo>,
    yew: yew_agent::oneshot::OneshotBridge<Yew>,
    leptos: PoolExecutor<Leptos>,
    transfer: PoolExecutor<Transferable>,
}
#[wasm_bindgen]
impl Workers {
    pub async fn open() -> Result<Self, String> {
        #[derive(Er)]
        struct OpenErr;

        let echo = AktorWorkerNew::<Echo> {
            name: "echo".into(),
            program: "/worker.js?aktor".into(),
            stuck: AktorStuck::Kill,
            config: (),
            options: AktorWorkerOptions {
                max_outstanding_calls: 32,
                max_outstanding_bytes: 4 * 1024 * 1024,
            },
        };

        let aktor = aktor_main(AktorMainSetup {
            start: async |app| app.start(echo, ()).await,
            grace: Duration::from_secs(5),
            on_close: |_| {},
        })
        .await
        .er_report()?;

        Ok(Self {
            aktor,
            gloo: Gloo::spawner().with_loader(true).spawn("/worker.js?gloo"),
            yew: Yew::spawner()
                .with_loader(true)
                .as_module(true)
                .spawn("/worker.js?yew"),
            leptos: PoolExecutor::new(1).er(|| OpenErr).er_report()?,
            transfer: PoolExecutor::new(1).er(|| OpenErr).er_report()?,
        })
    }

    pub async fn run(&mut self, name: &str, input: &str, calls: u32) -> Result<f64, String> {
        round(input, calls, async |value| {
            Ok(match name {
                "pakke" => echo(&self.aktor, value).await,
                "Gloo" => self.gloo.run(value).await,
                "Yew" => self.yew.run(value).await,
                "Leptos" => self.leptos.run(value).er("Leptos")?.1.await,
                "Leptos transferable" => {
                    let Payload::Bytes(bytes) = value else {
                        er_bail!("transfer expects bytes");
                    };
                    let input = Transfer {
                        bytes: Uint8Array::from(bytes.as_slice()),
                    };
                    let output = self.transfer.run(input).er("Leptos transferable")?.1.await;

                    Payload::Bytes(output.bytes.to_vec())
                }
                _ => er_bail!("unknown worker"),
            })
        })
        .await
        .er_report()
    }

    pub async fn close(&self) -> Result<(), String> {
        self.aktor.close_now().await.into_result().er_report()
    }
}
