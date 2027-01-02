# Browser threads (shared Wasm memory)

Enable `browser_threads` and use `AktorKind::BrowserThread` to share the page's Rust heap (`SharedArrayBuffer`). You can send a `Vec` without copying it. Arguments, results and setup closures need `Send`. The actor can keep `Rc` and JS objects it creates on the worker.

```rust
#[aktor]
async fn process(state: &mut Processor, bytes: Vec<u8>) -> Vec<u8> {
    state.process(bytes)
}

let bytes = process(&processor, bytes).await;
```

Don't block the worker's event loop in a call. If your job waits on a JS timer or promise use `aktor_spawn_local` (the JS objects aren't `Send`).

Workers share globals, so single threaded SQLite breaks here even with one connection per actor. Use [`AktorWebWorkerNew`](../worker/README.md) for a worker with its own memory.

## Locks

Don't use `lock()` on the page, a busy lock can stop it with `Atomics.wait cannot be called in this context` (including with a std mutex). Use `try_lock()` or [`aktor_latest`](../../aktor/docs/reference.md#aktor_latest).

Workers can wait for each other. Aktor enables `nightly` for `parking_lot` 0.13. If a dependency uses 0.12 enable `nightly` on that version as well or the waiting worker can crash.

## Crashes

Close resources in `end`, `wasm-bindgen` skips thread local destructors. [`panic=unwind`](#catching-panics) lets the actor run `end` after a call panics.

Out of memory, stack overflow and `unreachable` kill the whole worker. With `panic=abort` a panic or an uncaught JS exception does the same. If an actor dies its app or runner closes with the crash in the report.

A trap skips destructors. You can start another worker.

- The page runs `end` for threads and tasks that crashed with the worker. Actors on that worker skip `end`.
- Any mutex the worker held stays locked until reload.
- If the worker owned an `AktorLatestWriter`, the reader won't get `WriterGone`. A `.latest()` reader can wait forever.

A crash closes runners started on that worker. If you passed one in, close it yourself. Use `runner.wait_until_closed().await`, `on_close` on the dead worker can't send you anything. Stuck synchronous code needs a reload.

## Workers get used again

Set your thread locals on startup! An actor or [`aktor_thread`](../../aktor/docs/browser.md#thread) can reuse a worker with the last actor's values.

`spawn_local` keeps the worker busy. Cancel your `setTimeout` and promise callbacks or they can run during the next actor's call.

Only the page can open a new worker or hand over the object in `ticket.take()`.

## Build

On stable Rust install `rust-src` and rebuild `std` with atomics like [build.sh](build.sh).

```sh
RUSTFLAGS='-C panic=unwind -Zllvm-target-feature=+atomics -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=1073741824 -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base' \
    RUSTC_BOOTSTRAP=1 cargo build -Zbuild-std=std,panic_unwind --target wasm32-unknown-unknown --release
```

`--max-memory` limits the heap and stacks together to 1 GiB. Going over aborts the page. Crashed threads don't free their 2 MiB stacks so you can run out of room for new ones until you reload.

All threads share the allocator lock. Implement just `alloc` and `dealloc` to use `GlobalAlloc`'s default `alloc_zeroed` and `realloc`. They zero and copy outside the lock (but now growing a `Vec` always copies it).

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

For Wasm exceptions and `Atomics.waitAsync` use Chrome 137, Safari 18.4 or Firefox 145 or newer. With `panic=abort` it's Chrome 90 and Safari 16.4.

Match `wasm-bindgen-cli` to the `wasm-bindgen` version in Cargo.lock. Run `wasm-bindgen --target web --out-dir pkg` on the `.wasm` and serve the page with these headers.

```text
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

If you bundle the bindings into the page, serve the whole `pkg` folder (including `snippets/`) and set `globalThis.aktorProgram = "/pkg/app.js"` before startup.

Don't touch `window` or `document` at the top level of a `wasm-bindgen` snippet. Every worker loads every snippet.

### Catching panics

`panic=unwind` adds about 10 percent to the Wasm download for a real app and up to 50 percent for a tiny page. To use abort set `PANIC=abort` for [build.sh](build.sh) or build with `-C panic=abort` and `-Zbuild-std=std,panic_abort`.

If the page runs out of memory, overflows the stack or hits `unreachable`, `wasm-bindgen` stops the page and all its threads with unwind. With abort the threads keep running.

If you're using unwind, `wasm-bindgen` 0.2.130 requires exported futures to be `UnwindSafe`. Actor handles aren't, so wrap the future.

```rust
#[wasm_bindgen]
pub async fn start() -> String {
    AssertUnwindSafe(boot()).await
}
```

If you export a `Page` that holds the app, its `&self` methods need `impl RefUnwindSafe for Page {}`.
