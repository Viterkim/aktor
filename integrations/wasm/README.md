# Local actors in Wasm

Running local `aktor` actors inside Wasmi without any browser or WASI imports. In this [example](src/lib.rs) the executor and clock run inside the Wasm instance.

The host passes the high and low halves of a fresh nonzero 128 bit ID to `aktor_check(high, low)`, which the instance uses for `AktorLocalMainSetup.failure_ids`.
