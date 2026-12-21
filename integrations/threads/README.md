# Browser threads (shared Wasm memory)

Browser actors running on shared Wasm memory (`SharedArrayBuffer`), so a worker shares your app's Rust heap and you can send a `Vec` straight across without serializing or copying bytes.

With the `wasm_threads` feature, use `kind: AktorKind::BrowserThread(AktorStuck::Kill)`.

```rust
#[aktor]
async fn process(state: &mut Processor, bytes: Vec<u8>) -> Vec<u8> {
    state.process(bytes)
}

let bytes = process(&processor, bytes).await.er(())?;
```

Calling `process` returns a delivery result around `Vec<u8>`. Args, results and setup closures need `Send`, while the actor's state can still hold `Rc` and JS objects created on that worker.

Because workers share globals too, single threaded SQLite will break here even with one connection per actor (use [`AktorWorkerNew`](../worker/README.md) when a worker needs its own memory).

Close resources in `end` (`wasm-bindgen` skips thread local destructors). Stuck synchronous code or a Wasm trap needs a reload.

## Build

Use stable Rust with `rust-src` and `RUSTC_BOOTSTRAP=1` to rebuild `std` with atomics. These are the flags [build.sh](build.sh) uses.

```sh
RUSTFLAGS='-C target-feature=+atomics,+bulk-memory,+mutable-globals -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=1073741824 -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base' \
    RUSTC_BOOTSTRAP=1 cargo build -Zbuild-std=std,panic_abort --target wasm32-unknown-unknown --release
```

Here `--max-memory` caps shared memory at 1 GiB, including a 2 MiB stack per thread. The page aborts if an allocation needs more.

All your threads share one allocator lock too. While the page clears or moves a big `Vec`, any thread that allocates is stuck until it's done. Put this in your app.

```rust
struct Heap;
unsafe impl GlobalAlloc for Heap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static HEAP: Heap = Heap;
```

It looks like it does nothing. But now Rust uses the `alloc_zeroed` and `realloc` that come with `GlobalAlloc`, and they clear and move your data after the lock is free again. The price is that a growing `Vec` gets copied every time.

Match `wasm-bindgen-cli` to `integrations/Cargo.lock` and serve the page with these headers.

```text
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

If you bundle the bindings into the page, serve the whole `pkg` folder from `wasm-bindgen --target web` (including `snippets/`) and set `globalThis.aktorProgram = "/pkg/app.js"` before startup.

Every browser thread loads every `wasm-bindgen` snippet. Touching `window` or `document` at the top level breaks workers even if only the page calls your code.
