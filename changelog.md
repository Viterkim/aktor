# Changelog

## 0.0.21

There's one app now, `aktor_app(AktorAppSetup { .. })` gives you an `AktorApp` right away without async. `aktor_main`, `AktorMain`, `AktorMainSetup` and `AktorMainStarting` are gone, start your actors with `aktor_start(&app, actor).await` instead of in a boot closure. Call functions on the handle you get back, `app` is only for closing.

If an actor can't start you get the error and the app keeps running. Use `aktor_run(app, run).await` in `main`, it closes the app when `run` returns, fails or panics, and when an actor crashes while `run` waits for it.

`aktor_runner(..)` replaces `aktor_empty_runner` and `aktor_own_runner` and isn't async anymore. Pass `AktorRunnerSetup::InApp { app: &app, on_close }` or `AktorRunnerSetup::Alone { on_close, grace, at_drop }`. For one actor use `aktor_start(runner, actor).await` and keep the `AktorRunnerOf` like before. For several move your old `start` closure to `aktor_start_all(runner, boot).await`, it still closes them all and waits when one fails.

`start` can't take other handles as arguments in an app or runner, so move them in with `AktorStart::Ready(async move || open(db).await)` and drop the last argument on `AktorDefinition` and `AktorTryDefinition`.

`aktor_thread_async` and `aktor_task_local` are `aktor_task` now. Pass a name for an ordinary task on [all five setups](integrations/squares/app.rs). You can still pick `AktorTaskKind::TokioThread`, `TokioThreadOn(handle)`, `BrowserThread` or `BrowserLocal` in setup.

`aktor_blocking` reuses workers for `CanBeCut` and `CantStop`. Calls can queue and share thread locals. Give a blocking loop that runs for the life of the app its own thread with `aktor_thread`.

`aktor_slot` is `aktor_latest`, with `AktorLatestWriter` and `AktorLatestReader`.

For your own executor or Embassy, `aktor_main(AktorLocalMainSetup { .. })` is `aktor_local_app(AktorLocalAppSetup { .. })` and `AktorMainStarting` is `AktorStarting` in `local` and `embassy`.

## 0.0.20

You need Rust 1.100 now.

`AktorWorkNew`, `aktor_browser_thread` and `aktor_browser_thread_tied` are gone, so switch those to [`aktor_thread`, `aktor_thread_async` or `aktor_task`](aktor/docs/reference.md) (or `aktor_blocking` if you just have one slow function).

Change `work.reply.await.into_result()` to `work.answer.await`, and `abort()` to `stop()`.

You now pass a third argument to `aktor_spawn` and `aktor_spawn_local` for what happens if the job ends on its own. Pass `AktorIfItEnds::OwnerGoesOn` to keep the app running.

If you drop a call before it starts, aktor cancels it. Use `.push()` when it has to run.

Set `grace` to `AktorLimit::For(duration)` or `AktorLimit::Wait` (one limit for the whole close), and delete `grace` from `AktorRunnerSetup`. `stuck` is gone as well, so write `AktorKind::TokioThread` without braces.

`on_close`, `close_now()` and `close_with(..)` give you a `Result` now.

For Web Workers you pass the same `start` and `end` as on desktop, and put the contract on your state (see the [worker README](integrations/worker/README.md)).

In `aktor-remote`, add `Aktor` to the front of the type names and change `.retry(..)` to `.attempts(n)`. You can also build a client without pulling in the server.

Enable the `transport` feature if you import `Pak` from aktor. Rename the features `wasm_threads`, `wasm_browser_workers` and `wasm_browser_worker_server` to `browser_threads`, `web_workers` and `web_worker_server`.

If you don't need actors you can use `aktor_app`, or `aktor_empty_runner` to stop a group of threads or tasks together. In a library you can keep your own runner with `aktor_own_runner`. You can also start a thread outside the app with `aktor_beside` or run something later with `aktor_after`.

Use `aktor_sleep` on a thread when you want a sleep that wakes on stop, `aktor_wait_for` or `aktor_block_for` to wait with a timeout, and `aktor_on_slow_stop` to log whatever is stuck on close.

You can put `#[aktor]` on a normal `fn` now (no `async` needed). If you want to save changes in the background, `AktorHooks` has a `turn` hook that runs after each call.

A `BrowserThread` gives you a normal `Aktor<S>` now, and you can move a canvas or port to another browser thread with `aktor_ticket`. `aktor_browser_sleep` and `aktor_browser_yield` return `bool` now instead of `AktorThreadState`. Browser threads and Web Workers can survive a panic if you build with the flags in the [threads README](integrations/threads/README.md).

Renamed `AktorReady { state, ready }` to `AktorOpened { state, opened }`, `AktorProcess::End` to `Exit`, `AktorJob::DropAtStop` to `AktorAtStop::CanBeCut` and `FinishBeforeEnd` to `MustFinish`.

Also renamed `AktorStartError::Application` to `Failed`, `AktorShutdownError` to `AktorCloseError`, `AktorJobError` to `AktorWentError`, `AktorTask` to `AktorOnTask`, `AktorRunnerHandle` to `AktorInRunner`, `AktorSlot` to `AktorSlotWriter`, `AktorNewest` to `AktorSlotReader` and `AktorWorkerNew` to `AktorWebWorkerNew` (same for the other worker types).

Plus a pile of shutdown fixes, and less memory use.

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

You can pass any std error to `start`, `end`, `work`, jobs and `close_with` now, and you see its sources in the report. You can delete your `From<YourError> for (YourError, String)`, with it you get "type annotations needed" on `start` and `close_with`. You can't pass something that's only `Debug + Display` to `close_with` anymore.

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
