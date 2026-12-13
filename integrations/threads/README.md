# Browser threads (shared Wasm memory)

Browser actors running on shared Wasm memory (`SharedArrayBuffer`), so a worker shares your app's Rust heap and you can send a `Vec` straight across without serializing or copying bytes.

```rust
#[aktor]
async fn process(state: &mut Processor, bytes: Vec<u8>) -> Vec<u8> {
    state.process(bytes)
}

let bytes = process(&processor, bytes).await.er(())?;
```

Calling `process` returns a delivery result around `Vec<u8>`. With the `wasm_threads` feature, point `AktorKind::BrowserThread { stuck: AktorStuck::Kill, program: "/pkg/app.js".into() }` at your `wasm-bindgen` module. Args, results and setup closures need `Send`, while the actor's state can still hold `Rc` and JS objects created on that worker.

Because workers share globals too, single threaded SQLite will break here even with one connection per actor (use [`AktorWorkerNew`](../worker/README.md) when a worker needs its own memory).

## Build

You'll need stable Rust with `rust-src` and the `RUSTC_BOOTSTRAP=1` from [build.sh](build.sh) (for rebuilding `std` with atomics) and `wasm-bindgen-cli` matching `integrations/Cargo.lock`, plus COOP/COEP headers on the page for `SharedArrayBuffer`:

```text
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

Keep resources inside the actor state so `end` can close them (`wasm-bindgen` skips thread local destructors, and stuck synchronous code or a Wasm trap can't be cleaned up until reload).
