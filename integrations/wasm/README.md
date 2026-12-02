# Local actors in Wasm

Running local `aktor` actors inside Wasmi without any browser or WASI imports, where everything stays in the Wasm instance and the host drives the futures and timers. The host passes the high and low halves of a fresh nonzero 128 bit ID to `aktor_check(high, low)`, which the instance uses for `AktorSetup.producer` and standalone channels.

[Example](src/lib.rs)
