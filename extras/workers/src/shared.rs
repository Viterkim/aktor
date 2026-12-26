use super::{round::round, *};
use er::*;
use std::{
    panic::{AssertUnwindSafe, RefUnwindSafe},
    time::Duration,
};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub struct Shared {
    actor: AktorMain<Aktor<Echo>>,
}
impl RefUnwindSafe for Shared {}
#[wasm_bindgen]
impl Shared {
    pub async fn open() -> Result<Self, String> {
        let echo = AktorNew {
            name: "shared echo".into(),
            kind: AktorKind::BrowserThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || Echo),
            end: (),
        };

        let actor = AssertUnwindSafe(aktor_main(AktorMainSetup {
            start: async |app| app.start(echo, ()).await,
            grace: Duration::from_secs(5),
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            process: AktorProcess::KeepRunning,
        }))
        .await
        .er_report()?;

        Ok(Self { actor })
    }

    pub async fn run(&self, input: &str, calls: u32) -> Result<f64, String> {
        AssertUnwindSafe(round(input, calls, async |value| {
            Ok(echo(&self.actor, value).await)
        }))
        .await
        .er_report()
    }

    pub async fn close(&self) -> Result<(), String> {
        AssertUnwindSafe(self.actor.close_now()).await.er_report()
    }
}
