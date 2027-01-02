#[path = "app.rs"]
mod app;

use crate::spawn_driver;
use aktor::{AktorTaskKind::Task as Loop, *};
use app::Meter;
use core::{num::NonZeroU128, time::Duration};
use embassy_executor::Spawner;
use er::*;

type MeterHandle = AktorEmbassy<Meter>;
type App = AktorApp<MeterHandle, embassy::AktorGroup>;

#[derive(Er)]
pub struct StartErr;
pub async fn start(spawner: Spawner) -> ErResult<(), StartErr> {
    let meter = AktorNew {
        name: "meter".into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || Meter(0)),
        end: (),
    };
    let app = aktor_local_app(AktorLocalAppSetup {
        failure_ids: NonZeroU128::MIN,
        clock: local::clock::Embassy,
        on_failure: |_| {},
        spawn: move |driver| spawn_driver(spawner, driver),
        start: async move |app| app.start(meter, ()).await,
        on_close: |_| {},
        grace: AktorLimit::For(Duration::from_secs(5)),
    })
    .await
    .er(())?;

    let result = app::run(&app, &app).await;
    let closed = app.close_now().await;
    result.er(())?;
    closed.er(())
}
