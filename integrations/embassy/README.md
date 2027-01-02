# Embassy + alloc

Enable `embassy` for `no_std` + `alloc`. `EmbassyLocal` runs on your executor so you can have an `Rc` in the sensor.

```rust
use core::time::Duration;

async fn boot(app: &embassy::AktorStarting) -> AktorEmbassy<Sensor> {
    app.start(sensor_setup(), ()).await
}

#[derive(Er)]
struct SpawnDriverErr;

let app = aktor_local_app(AktorLocalAppSetup {
    on_failure: |(_, report)| log::warn!("{report}"),
    failure_ids: boot_id,
    clock: local::clock::Embassy,
    spawn: move |driver| -> ErResult<(), SpawnDriverErr> {
        spawner.spawn(setup_driver(driver).er(())?);
        Ok(())
    },
    start: boot,
    on_close: |closed| if let Err((_, report)) = closed { log::error!("{report}") },
    grace: AktorLimit::For(Duration::from_secs(5)),
}).await.er(())?;

let count = record_many(&app, [4, 5]).await.er(())?;
```

Write an Embassy task like `setup_driver` that just awaits the `LocalFuture` (keep polling it through shutdown).

Use a fresh random `NonZeroU128` for `boot_id` so failure IDs stay unique across reboots. Your board supplies the allocator, panic handler and `embassy-time` driver.

If you need to call the sensor from another core enable `embassy_cross_core` with a cross core critical section (see `shared_sensor_setup` in [the example](src/lib.rs)).

From the repo root run `bash scripts/check.sh embassy`.
