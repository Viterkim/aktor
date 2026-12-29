# Local actors in Wasm

In [the example](src/lib.rs) the executor and clock run inside Wasmi without any browser or WASI imports. You just pass the two halves of a fresh nonzero 128 bit ID to `aktor_check(high, low)` for `AktorLocalMainSetup.failure_ids`.
