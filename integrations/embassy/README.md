# Embassy + alloc

Running `aktor` on embedded (`no_std` + `alloc`) with Embassy timers and executors.

```rust
use core::time::Duration;

#[derive(Er)]
struct SpawnDriverErr;

let (sensor, _) = aktor_start(AktorSetup {
    producer: boot_id,
    actors: sensor_setup(),
    on_close: |report| close_application(report),
    grace: AktorLocalGrace {
        duration: Duration::from_secs(5),
        spawn: move |driver| {
            spawner.spawn(setup_driver(driver).er(())?);
            Ok::<(), (SpawnDriverErr, String)>(())
        },
    },
}).await.er(())?;

let count = record_many(&sensor, [4, 5]).await.er(())?;
```

With the `embassy` feature and an allocator, `EmbassyLocal` keeps the actor on your executor so its state can hold `Rc` (keep polling the driver through shutdown). Enable `embassy_cross_core` with a cross core critical section to call it from another core (see `shared_sensor_setup` in the example).

Your board supplies the panic handler and `embassy-time` driver. Pass a fresh random `NonZeroU128` in `AktorSetup.producer` so failure IDs stay unique across reboots. Run the checks from the repo root with `bash scripts/check.sh embassy`.

[Example](src/lib.rs)
