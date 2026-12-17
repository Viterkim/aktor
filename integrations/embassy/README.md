# Embassy + alloc

With `embassy` and an allocator you can use `EmbassyLocal` on your board's executor (`no_std` + `alloc`). The state can hold `Rc`.

Your board supplies the panic handler and `embassy-time` driver. Pass a fresh random `NonZeroU128` in `AktorSetup.producer` so failure IDs stay unique across reboots.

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

Keep polling the driver through shutdown. To call the actor from another core, enable `embassy_cross_core` with a cross core critical section (see `shared_sensor_setup` in the [example](src/lib.rs)).

Run the checks from the repo root with `bash scripts/check.sh embassy`.
