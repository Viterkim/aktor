# Extras

Run the benches from [performance.md](../aktor/docs/performance.md) in `extras/`.

Direct calls, tasks, casts and dedicated threads

```sh
cargo run --release
```

Encoded size and CPU time to encode and decode the same values with each library

```sh
cargo run --release --bin data
```

How much Rust `#[aktor]` and `AktorData` generate (bytes without whitespace)

```sh
cargo run --release --bin macros
```

Round trips over TCP and Unix sockets

```sh
cargo run --release --bin remote
```

Web Workers and a shared Wasm thread need Chromium and `wasm-bindgen-cli` matching `wasm-bindgen` in [workers/Cargo.lock](workers/Cargo.lock).

```sh
cargo run --release --bin workers
```

[checks/](checks/) has the browser and Wasm runners for aktor's own checks.
