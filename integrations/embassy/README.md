# Embassy + alloc

Running `aktor` on embedded (`no_std` + `alloc`) with Embassy timers and executors.

```rust
use core::time::Duration;

let (sensor, _) = aktor_start(AktorSetup {
    producer: boot_id,
    actors: sensor_setup(spawner),
    on_close: |report| close_application(report),
    grace: Duration::from_secs(5),
}).await?;

let count = record_many(&sensor, [4, 5]).await??;
```

The outer result is the local mailbox, and the inner one is `record_many`'s own result.

With the `embassy` feature and an allocator, `EmbassyLocal` keeps the actor on your executor so its state can hold `Rc` (keep polling the driver through shutdown). Enable `embassy_cross_core` with a cross core critical section to call it from another core (see `shared_sensor_setup` in the example).

Your board supplies the panic handler and `embassy-time` driver. Pass a fresh random `NonZeroU128` in `AktorSetup.producer` so failure IDs stay unique across reboots. Run the checks from the repo root with `bash scripts/check.sh embassy`.

[Example](src/lib.rs)
