# Browser threads (shared Wasm memory)

Browser actors running on shared Wasm memory (`SharedArrayBuffer`), so a worker shares your app's Rust heap and you can send a `Vec` straight across without serializing or copying bytes.

With the `browser_threads` feature, use `kind: AktorKind::BrowserThread { stuck: AktorStuck::Cancel }`.

```rust
#[aktor]
async fn process(state: &mut Processor, bytes: Vec<u8>) -> Vec<u8> {
    state.process(bytes)
}

let bytes = process(&processor, bytes).await;
```

Args, results and setup closures need `Send`, while the actor's state can still hold `Rc` and JS objects created on that worker.

A job that waits for a timer or a promise holds JS objects, so start it with `aktor_spawn_local` instead of `aktor_spawn`. And an actor can't block in a call like on desktop, its worker needs the event loop.

Because workers share globals too, single threaded SQLite will break here even with one connection per actor (use [`AktorWebWorkerNew`](../worker/README.md) when a worker needs its own memory).

The page can't wait for a lock. Call `lock()` there while a thread has it, also a `std` one, and you get `Atomics.wait cannot be called in this context` and the page stops. It only happens when both want it at the same moment, so you probably won't see it before your users do. Use `try_lock()` on the page, or send the value through a [slot](../../aktor/docs/examples.md#slots).

Two threads can wait for each other's `parking_lot` lock, aktor turns on what 0.13 needs for that. When a crate you use still has 0.12, turn on the `nightly` feature of that one yourself, or whoever has to wait crashes.

Close resources in `end` (`wasm-bindgen` skips thread local destructors). Stuck synchronous code needs a reload.

With [`panic=unwind`](#catching-panics) a panic is caught like on desktop and `end` runs. Running out of memory, a stack overflow or `unreachable` takes the whole worker, and with `panic=abort` every panic and every JS error nobody caught does. The runner or app it was in closes with the crash in its report and you can start it again. But the `end` of an actor never ran and nothing on its thread got dropped (a thread or a task still gets its `end`, on the page). A mutex it had locked stays locked until you reload the page (when it was one of aktor's own, the page says so after two seconds), and a slot whose writer was on it never says `WriterGone`, so its reader waits forever. It's the same for the results of a `.latest()` whose sender was on it.

The runners such a worker opened close with it, and so do its threads and tasks with `AktorLife::UntilDropped`, also when you gave their handles to the page. `UntilDone` goes on. A runner you only gave it stays open until you close it. An `on_close` was on that thread and can't run anymore, so wait with `wait_until_closed()` and not for a channel from it.

## Workers get used again

An actor or an [`aktor_thread`](../../aktor/docs/browser.md#thread) often gets a worker that ran another one before, because opening a new one is slow. Your thread locals from the last body are still in there. On desktop every body gets a fresh thread, so you only notice this in the browser. Set them again when your body starts. After an error or a panic the worker goes away and the next one gets a new one, so an `import()` that failed doesn't stay failed.

A `spawn_local` task you leave behind keeps its worker, and the next body goes to another one until that task is done. You don't have to look for those yourself. We don't see a closure you gave to `setTimeout` or a promise though, so clear it before the body returns or it fires in the middle of the next one.

Only the page can open a worker. A body or a runner you start from inside another one waits for the page when no worker is free, and a page that's busy drawing makes it wait longer. So does the one that picks up a ticket.

## Build

Use stable Rust with `rust-src` and `RUSTC_BOOTSTRAP=1` to rebuild `std` with atomics. These are the flags [build.sh](build.sh) uses.

```sh
RUSTFLAGS='-C panic=unwind -Zllvm-target-feature=+atomics -C link-arg=--shared-memory -C link-arg=--import-memory -C link-arg=--max-memory=1073741824 -C link-arg=--export=__wasm_init_tls -C link-arg=--export=__tls_size -C link-arg=--export=__tls_align -C link-arg=--export=__tls_base' \
    RUSTC_BOOTSTRAP=1 cargo build -Zbuild-std=std,panic_unwind --target wasm32-unknown-unknown --release
```

Here `--max-memory` caps shared memory at 1 GiB, including a 2 MiB stack per thread. The page aborts if an allocation needs more. A thread that crashed never gives its stack back, so something that crashes and starts again all the time runs into that cap, and then no new thread starts until you reload the page.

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

The browser needs Wasm exceptions and a working `Atomics.waitAsync`, that's Chrome 137, Safari 18.4 or Firefox 145 and newer. With `panic=abort` it's Chrome 90 and Safari 16.4.

Run `wasm-bindgen --target web --out-dir pkg` over the `.wasm` it built, with a `wasm-bindgen-cli` in the same version as the `wasm-bindgen` in your `Cargo.lock`. Serve the page with these headers.

```text
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

If you bundle the bindings into the page, serve the whole `pkg` folder from `wasm-bindgen --target web` (including `snippets/`) and set `globalThis.aktorProgram = "/pkg/app.js"` before startup.

Every browser thread loads every `wasm-bindgen` snippet. Touching `window` or `document` at the top level breaks workers even if only the page calls your code.

### Catching panics

`panic=unwind` is what catches a panic like on desktop. It makes your wasm bigger to download, about 10 percent for a real app and up to half for a tiny page, so you can also build with `-C panic=abort` and `-Zbuild-std=std,panic_abort`, and then a panic takes its worker with it. For [build.sh](build.sh) that's `PANIC=abort`.

Out of memory, a stack overflow and `unreachable` still take the worker. If that happens in your own code on the page, `wasm-bindgen` stops the page and every thread with it (with abort the threads go on).

With unwind `wasm-bindgen` up to 0.2.130 wants everything an exported async function holds to be `UnwindSafe`, and an actor handle isn't. Wrap it.

```rust
#[wasm_bindgen]
pub async fn start() -> String {
    AssertUnwindSafe(boot()).await
}
```

A struct you export with the app in it needs `impl RefUnwindSafe for Page {}` too, or its `&self` functions don't compile.
