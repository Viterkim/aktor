# Local actors in Wasm

You can run local actors in Wasmi without browser or WASI imports. In this [example](src/lib.rs) the executor and clock run inside the Wasm instance.

From the host, pass the two halves of a fresh nonzero 128 bit ID to `aktor_check(high, low)` for `AktorSetup.producer`.
