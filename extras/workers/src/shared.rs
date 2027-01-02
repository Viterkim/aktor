use super::{round::round, *};
use er::*;
use std::{
    panic::{AssertUnwindSafe, RefUnwindSafe},
    time::Duration,
};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub struct Shared {
    app: AktorApp,
    actor: Aktor<Echo>,
}
impl RefUnwindSafe for Shared {}
#[wasm_bindgen]
impl Shared {
    pub async fn open() -> Result<Self, String> {
        let echo = AktorNew {
            name: "shared echo".into(),
            kind: AktorKind::BrowserThread,
            start: AktorStart::Ready(async || Echo),
            end: (),
        };

        let app = aktor_app(AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        });
        let actor = AssertUnwindSafe(aktor_start(&app, echo))
            .await
            .er_report()?;

        Ok(Self { app, actor })
    }

    pub async fn run(&self, input: &str, calls: u32) -> Result<f64, String> {
        AssertUnwindSafe(round(input, calls, async |value| {
            Ok(echo(&self.actor, value).await)
        }))
        .await
        .er_report()
    }

    pub async fn close(&self) -> Result<(), String> {
        AssertUnwindSafe(self.app.close_now()).await.er_report()
    }
}
