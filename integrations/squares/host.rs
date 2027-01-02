#[path = "app.rs"]
mod app;

#[cfg(not(target_family = "wasm"))]
use crate::MeterKind;
#[cfg(all(target_family = "wasm", target_feature = "atomics"))]
use aktor::AktorKind::BrowserThread as MeterKind;
use aktor::*;
#[cfg(any(not(target_family = "wasm"), target_feature = "atomics"))]
use aktor::{Aktor as Actor, AktorTaskKind::Thread as Loop};
#[cfg(all(target_family = "wasm", not(target_feature = "atomics")))]
use aktor::{
    AktorKind::BrowserLocal as MeterKind, AktorLocal as Actor, AktorTaskKind::Task as Loop,
};
use app::Meter;
use er::*;

type App = AktorApp;
type MeterHandle = Actor<Meter>;

#[derive(Er)]
pub struct StartErr;
pub async fn start(app: App) -> ErResult<(), StartErr> {
    let meter = AktorNew {
        name: "meter".into(),
        kind: MeterKind,
        start: AktorStart::Ready(async || Meter(0)),
        end: (),
    };

    let result: ErResult<(), StartErr> = async {
        let meter = aktor_start(&app, meter).await.er(())?;
        app::run(&app, &meter).await.er(())
    }
    .await;

    let closed = app.close_now().await;
    result?;
    closed.er(())
}
