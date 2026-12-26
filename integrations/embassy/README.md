# Embassy + alloc

With the `embassy` feature and an allocator (`no_std` + `alloc`), `EmbassyLocal` keeps the actor on your executor so its state can hold `Rc`.

Your board supplies the panic handler and `embassy-time` driver. Pass a fresh random `NonZeroU128` in `AktorLocalMainSetup.failure_ids` so failure IDs stay unique across reboots.

```rust
use core::time::Duration;

async fn boot(app: &embassy::AktorMainStarting) -> AktorEmbassy<Sensor> {
    app.start(sensor_setup(), ()).await
}

#[derive(Er)]
struct SpawnDriverErr;

let app = aktor_main(AktorLocalMainSetup {
    on_failure: |(_, report)| log::warn!("{report}"),
    failure_ids: boot_id,
    clock: local::clock::Embassy,
    spawn: move |driver| -> ErResult<(), SpawnDriverErr> {
        spawner.spawn(setup_driver(driver).er(())?);
        Ok(())
    },
    start: boot,
    on_close: |closed| if let Err((_, report)) = closed { log::error!("{report}") },
    grace: Duration::from_secs(5),
}).await.er(())?;

let count = record_many(&app, [4, 5]).await.er(())?;
```

`setup_driver` is an Embassy task of your own that takes the `LocalFuture` and awaits it. Keep polling the driver through shutdown. To call the actor from another core, enable `embassy_cross_core` with a cross core critical section (see `shared_sensor_setup` in the [example](src/lib.rs)).

Run the checks from the repo root with `bash scripts/check.sh embassy`.
