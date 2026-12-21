use super::{round::round, *};
use er::*;
use std::time::Duration;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub struct Shared {
    actor: AktorMain<AktorCrossCore<()>>,
}
#[wasm_bindgen]
impl Shared {
    pub async fn open() -> Result<Self, String> {
        let echo = AktorNew {
            name: "shared echo".into(),
            kind: AktorKind::BrowserThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || ()),
            end: (),
        };

        let actor = aktor_main(AktorMainSetup {
            start: async |app| app.start(echo, ()).await,
            grace: Duration::from_secs(5),
            on_close: |_| {},
        })
        .await
        .er_report()?;

        Ok(Self { actor })
    }

    pub async fn run(&self, input: &str, calls: u32) -> Result<f64, String> {
        round(input, calls, async |value| {
            echo(&self.actor, value).await.er("shared echo")
        })
        .await
        .er_report()
    }

    pub async fn close(&self) -> Result<(), String> {
        self.actor.close_now().await.into_result().er_report()
    }
}
