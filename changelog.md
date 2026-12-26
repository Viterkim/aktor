# Changelog

## 0.0.20

Threads and tasks without an actor, with `aktor_thread`, `aktor_thread_async`, `aktor_task` and an `end` that always runs, see [Threads and tasks](aktor/docs/threads-and-tasks.md). `AktorWorkNew`, `aktor_browser_thread` and `aktor_browser_thread_tied` are gone, that's all one of those now.

- `aktor_app` for an app without actors, `aktor_empty_runner` for several that stop together, `aktor_own_runner` for a library without an app
- `aktor_beside` for something nobody waits for, `aktor_after` to run something later, `aktor_block_for` to wait with a limit
- `on_close` gets a `Result` with the report, and so do you from `close_now()` and `close_with(..)`
- `on_failure` hears what breaks while the app goes on, see [who hears it](aktor/docs/examples.md#who-hears-it-when-something-breaks)
- The report says which line panicked
- `settle` runs after every call, for [saving](aktor/docs/examples.md#saving) without anybody waiting for the disk
- `#[aktor]` works on a plain `fn`, and every function has `.latest()` and mocks
- A call is a normal `Future`. One you drop before it started doesn't run, use `.push()` for what has to happen
- Calls from before the close still run, and `end` runs after a call that hangs
- A `BrowserThread` gives you the same `Aktor<S>` as on desktop, with runners, jobs and presets
- `aktor_ticket` moves a canvas or a port to another browser thread
- Browser threads and Web Workers can catch panics with `panic=unwind`, the [threads README](integrations/threads/README.md) has the flags
- A Web Worker's contract goes on its state, and `aktor_serve::<Store>` takes the same `start` and `end` as desktop
- `aktor-remote` types start with `Aktor`, a client can be built without the server, `.retry(..)` is `.attempts(n)`
- `Pak` is only there with the `transport` feature, and `zeroize` lets you send a `#[pak(secret)]`

A lot of names are better now:

- `AktorStuck::Kill` is `Cancel` and `AktorProcess::End` is `Exit`
- `AktorJob::DropAtStop` is `AktorAtStop::CanBeCut` and `FinishBeforeEnd` is `MustFinish`
- `AktorReady { state, ready }` is `AktorOpened { state, opened }`
- `AktorSlot` is `AktorSlotWriter` and `AktorNewest` is `AktorSlotReader`
- `AktorTask` is `AktorOnTask` and `AktorRunnerHandle` is `AktorInRunner`
- `AktorOwnerTask` is `AktorJobReceipt`
- `AktorShutdownError` is `AktorCloseError`, and `AktorStartError::Application` is `Failed`
- `AktorWorkerNew` is `AktorWebWorkerNew`, and the same for the other worker types
- The features `wasm_threads`, `wasm_browser_workers` and `wasm_browser_worker_server` are `browser_threads`, `web_workers` and `web_worker_server`

Plus a pile of fixes.

## 0.0.19

Actors start one at a time now, in a `start` function you pass to `aktor_main`. Each one can get the handles of the ones before it, and whatever `start` returns is what you get back, like `app.db`.

`aktor_start` is `aktor_main`, `AktorSetup` is `AktorMainSetup` and `AktorStarted` is `AktorMain`. `aktor_run` is `aktor_runner`, it starts the same way and gives you an `AktorRunner<Server>` you can keep in a struct without `into_owner()`. Finite work has its `result()` on what `start` gave you. A panic in a runner's `start` fails only that runner with `AktorStartError::Failed`. `Local`, `Custom` and Embassy use `AktorLocalMainSetup` with your `clock` and `spawn`.

A start that can't fail (`AktorStart::Ready`, `Opened`, work and presets) gives you the handle straight from `app.start(..).await`, so drop the `?`, `.er(..)` or `match never {}` after it, and a runner `start` that did `.await.map(drop)` on one is now `{ runner.start(x, ()).await; }`. A helper returning one is `impl AktorDefinition<Handle, Needs>` without the `Infallible`, one that can fail is `impl AktorTryDefinition<Handle, OpenErr, Needs>` (same for `local::` and `embassy::`). A runner with one thread actor is `AktorRunnerOf<Database>`. A worker without a ready value gives you the worker instead of `(worker, ())`, for one with a value start `AktorWorkerNew { .. }.opened()` to get `(worker, ready)`.

Replace `.cast().await` with `.await` and `.send().await` with `.push()` (`.await` in `aktor-remote`). For `.timeout(..)` use your runtime's timer, like `tokio::time::timeout(duration, &mut reply)`. A local handle is `AktorLocal<Counter>` without the clock.

`AktorData` is its own crate now, [pakke](https://github.com/Viterkim/pakke). Write `#[derive(Pak)]` and `#[pak(max_len = 32)]`, `aktor::data::encode` is `pakke::encode` and `DataError` is `PakError`. Rebuild both sides of your workers and `aktor-remote`, and give your own `Codec` a `fn shape() -> String`.

In the browser, `stop()` on `AktorThreadOwner` and `AktorAudioWorkletOwner` is `close_now()` and `aktor_browser_sleep` returns `AktorThreadState` instead of a `bool`. Added `aktor_browser_thread_tied` for a thread that lives as long as the worker that started it, `aktor_browser_yield` to give the browser a turn between chunks of work and `stop.until_stopped(future)` to wait for something without missing the stop.

## 0.0.18

Added `aktor_browser_thread` for Web Workers without an actor, `aktor_browser_frames` for drawing and `aktor_browser_audio_worklet` for sound. You can use `aktor_slot` for the newest value, `AktorBell` to wait on several slots and `aktor_samples` for audio.

`AktorKind::BrowserThread { stuck, program }` is now `AktorKind::BrowserThread(stuck)`. If you bundle the bindings, serve the whole `pkg` folder and point `globalThis.aktorProgram` at the JS file before startup.

`AktorStartError::Initializer { error }` is now `AktorStartError::Application(error)`. A finite work's own `Err` now comes out of `result()` itself as `AktorRunnerError::Application(error)` (or `Ended`) with the close report, so use `runner.result().await.er(())?` and drop the `.er_flat()` and any check on the product. For fallible work the type is `AktorRunner<H, P, E>` (`E` is an `AktorBranch` for tuples).

`runner.clone()` and `owner.clone()` don't compile anymore, they cloned the call handle and the copy didn't keep the runner alive. Write `(*runner).clone()` for a handle, or put the runner in an `Arc` or `Rc` to share it.

`aktor_serve` errors are now `(AktorServeError, String)`. Use `(E, String)` instead of `ErTree<E>` for `AktorData` and read codec errors in the report (`DataReason` is private).

When a call finishes just as its runner closes, you get the result instead of `AktorRunnerEnded`.

## 0.0.17

`aktor::worker::serve_setup` is now `aktor_serve`.

When an actor ends by itself and closes the rest, the report says which one (`Shutdown complete after encoder ended`).

You can pass any std error to `start`, `end`, `work`, jobs and `close_with` now, and you see its sources in the report. You can delete your `From<YourError> for (YourError, String)`, with it you get "type annotations needed" on `start` and `close_with`. You can't pass something that's only `Debug + Display` to `close_with` anymore, map an `anyhow::Error` into the pair like for `start`.

## 0.0.16

`AktorNew` is now `{ name, kind, start, end }` with optional `.capacity(n)` (64 without it) and `.hooks(..)`. `AktorWork::run` is now `AktorWorkNew { name, kind, work, job }`. For `AktorStart::Opened` and `TryOpened`, return `AktorReady { state, ready }` from `start`.

Added `.push()` to queue calls in order from sync code and `app.close_with(result)` to include errors in the close report. Dropping a `latest` receiver doesn't drop the waiting input anymore, it still runs.

Calls, requests and replies now have `Aktor` names at the crate root (`AktorCall`, `AktorOperation`, `AktorRequest`, `AktorReply`, `AktorLatestSender`, `AktorLatestResults`). `local::Handle`, `cross_core::Handle`, `embassy::Handle` and `worker::Worker` are now `AktorLocal`, `AktorCrossCore`, `AktorEmbassy` and `AktorWorker`.

For `Local`, `Custom` and Embassy, move the spawner to `grace: AktorLocalGrace { duration, spawn }`. Use `aktor_start` instead of `cross_core::channel` and `run_with`.

Replace `AktorKind::BrowserWebWorker` with `program` and `stuck` on `AktorWorkerNew`. `worker::Options.capacity` is now `AktorWorkerOptions.max_outstanding_calls` and `AktorWorkerContract::EndError` is gone. Use `TryOpened` for workers returning a ready value and rebuild both sides. `AktorData` length limits must be constant expressions.

In `aktor-remote`, `Server::listen` is now `listen` and you call it in the `start` of its own actor, so the app closes it for you (no more `server.shutdown()`, `server.wait()` or `shutdown_timeout`). Errors from a single client go to `on_client_error`. `build` is gone, the handshake already compares your types. For an `AktorData` impl written by hand there's `VERSION`.

For shared Wasm memory (`BrowserThread`), use stable Rust with `RUSTC_BOOTSTRAP=1` instead of nightly.

Plus faster task calls, casts and `AktorData`, and a pile of shutdown and report fixes.

## 0.0.15

`AktorGroupStuck` is now `AktorProcess` and `AktorGrace.stuck` is `process`. `AktorProcess::End` (was `AbortProcess`) exits the process after `on_close`, with exit code 1 if something failed, so `main` can call actors directly. `close_now()` returns the close future, so closing and waiting is `app.close_now().await`. Use `KeepRunning` for tests and servers that do more after the close.

Local calls return the function's result directly like main calls (`aktor::local::AktorDeliveryError` is gone, drop the `.unwrap()`), local `latest` returns `Option<O>`, and `AktorKind::BrowserLocal` runs as a runner with `aktor_run` without needing `Send`.

`AktorJobError` is now `Application(E)` or `Unfinished` with `E` defaulting to `Infallible`, the kind fns are gone (`AktorKind::TokioLocal { executor: &set }`, same for `BevyTask`, `BevyLocal` and `BrowserThread`), intervals only use `AktorInterval::new`, `completion()` and `shutdown()` on local handles are removed, import `Aktor` from the crate root and dispatch items from `aktor::dispatch`, and `.retry()` needs the `remote` feature.

Plus a pile of shutdown and report fixes.

## 0.0.14

Swapped `Args` before `O` on `AktorDefinition`, `local::AktorDefinition`, and `embassy::AktorDefinition`, so helpers taking sibling handles can write `impl AktorDefinition<Handle, StartErr, (Dep,)>` without a placeholder `()`. Callers that passed a custom opened value now write `AktorDefinition<Handle, StartErr, (), Opened>` (or `local::AktorDefinition<Handle, StartErr, Group, (), Opened>`). `local::AktorDefinition` is now also exposed with just the `local` feature.

Fixed `aktor-remote` `.cast()` conversion on an admitted call to wait for the server's detach acknowledgement instead of treating a lost connection or EOF as success, and fixed `aktor` compiling with `--features tokio` on `wasm32-unknown-unknown`.

Fixed `AktorData` and `#[aktor]` macro hygiene for shadowed `stringify!`, `str`, and `bool`, and made local mailbox waiter cancellation and remote latest-session cleanup faster.

## 0.0.13

Lifecycle redesign. Main actors start once with `aktor_start` and return your function's result directly, while things that come and go run as runners with `aktor_run` (returning `Result<_, AktorRunnerEnded>`, closed on drop).

Setup uses `AktorNew` with all fields required, calls take the handle or state directly (`op(&app, input)`), `.admit()` is now `.send()`, and closing goes through one path (`close_now()`, `wait_until_closed()`, and `on_close`) stopping runners first and main actors in reverse order.

Added `AktorWork::run` for finite work, `aktor_spawn` / `handle.spawn` for background jobs (`DropAtStop` or `FinishBeforeEnd`), `#[aktor(latest)]` on runners, and `.timeout()` on runner calls.

Browser workers now use a single `AktorWorkerContract` trait with an automatic build ID, `aktor-remote` checks derived `AktorData` layouts in the handshake (rebuild both sides), and test presets run alongside real actors with `testing::drive`. Plus a pile of reliability and performance fixes.

## 0.0.12

Fix cancel/cleanup.

## 0.0.11

Fixed lost startup errors and shutdown hangs. Faster native calls and AktorData encoding.

## 0.0.10

Requires Rust 1.95. Updated parking_lot to 0.13.

Optional browser workers choose failure behavior during setup. Their ordinary calls return delivery errors.

Fixed shutdown deadlocks involving queued calls. Lifecycle code can use `admit()` and `receive_settled()` to get a call's outcome before cleanup finishes.

Browser shutdown now returns `Retirement`. Cleanup that finishes with an error still confirms retirement. Interrupted cleanup leaves retirement unconfirmed. Attach external joins during construction.

Renamed:

- `Actor` to `AktorControl`, accessed through `.control` instead of `.actor`.
- `ActorError` and `ActorResult` to `AktorStateError` and `AktorStateResult`.
- `ActorFailure` to `AktorFailureReport`.
- `ActorOutcome` to `AktorOutcome`.

## 0.0.9

`BrowserThread` shares Wasm memory, so you can pass `Send` values without encoding them.

`aktor-remote` calls `#[aktor(remote)]` functions over Unix sockets, TCP and optional UDP.

Workers and remote calls use `AktorData`. For Serde, enable `serde` and use `#[aktor(serde)]`. Rebuild both sides to use the new encoding.

Test presets let you override function responses.

`ActorArgs` is now `AktorArgs`.

## 0.0.8

Timeouts keep their deadline during shutdown.

Fixed worker registration in release builds.

Saved reports use `AktorDiagnostic` and include startup rollback. Use `.error` for lifecycle failures and `.diagnostics` for worker setup and cleanup reports.

Group control returns `AktorGroupError`. `run()` returns `AktorRunError`. `AktorShutdownReport` no longer implements `Error`.

## 0.0.7

Lifecycle errors print a short message by default. Use `{err:#}` for full diagnostics. Fixed missing and repeated diagnostics from setup and cleanup.

## 0.0.6

Fixed startup and cleanup reporting, worker failures and shutdown after the caller runtime exits.

## 0.0.5

Typed setup and shutdown hooks, removed the public try calls.

Fixed shutdown cleanup.

## 0.0.4

Complete redesign.

## 0.0.3

Redesign.

## 0.0.2

Fixed macro name collisions.

## 0.0.1

Initial version.
