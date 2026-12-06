# Changelog

## Unreleased

Native apps can end their process after the close now. `AktorGroupStuck` is `AktorProcess` and the `AktorGrace` field `stuck` is `process`. `AbortProcess` became `AktorProcess::End`, it still kills a process stuck past grace and now also exits after `on_close`, 0 for a clean close and 1 if anything failed, even when `main` is stuck in a call to an actor that crashed. So `main` can call your actors directly, the spawned work task and `wait_until_closed()` can go. `KeepRunning` didn't change, and tests that read the report after the close want it, `End` takes the test binary down with it.

`close_now()` returns the same wait as `wait_until_closed()`, so closing and waiting is one line. A plain `close_now();` still works in a `Drop` or a sync handler.

```rust
// before
stuck: AktorGroupStuck::AbortProcess,
runner.close_now();
let report = runner.wait_until_closed().await;

// after
process: AktorProcess::End,
let report = runner.close_now().await;
```

Local calls answer like main calls now. A call returns exactly what the function declares, and a call into a local actor that closed stays pending, same as a native main. `aktor::local::AktorDeliveryError` is gone, so drop the `.unwrap()` or the extra `?` layer.

```rust
// before
let count = add(&sensor, 3).await.unwrap()?;
let reply = add(&sensor, 3).send().await.unwrap();
add(&sensor, 3).cast().await.unwrap();

// after
let count = add(&sensor, 3).await?;
let reply = add(&sensor, 3).send().await;
add(&sensor, 3).cast().await;
```

`latest` results on a local actor give the output itself too, `results.next().await` is `Option<O>`.

`completion()` and `shutdown()` on local handles are gone. A local actor closes with its group or runner, so close and wait on that, `runner.close_now().await`.

Short lived page work runs as a runner. `AktorKind::BrowserLocal` members start under `aktor_run`, take `AktorWork::run`, and their runner handle takes `spawn`. A call through the runner gives `Result<_, AktorRunnerEnded>` like every other runner, and a sibling handle leaked out of a closed runner panics with the actor's name instead of hanging.

```rust
// before, a main page actor and its delivery result
let value = capture(&page, input).await.unwrap();

// after, a runner, AktorRunnerEnded once it closed
let value = capture(&runner, input).await?;
```

Nothing on the page needs `Send`. On wasm a runner's `result()` and its work's product drop the `Send` bound, a worker runner's result included, so a capture can hand back an `Rc` or a `JsValue`. Native runners still want `Send`.

`aktor_stopping()` works inside local actors with `std` and their jobs too, the page included. It flips when the actor's mailbox closes, so page work can notice its runner closing and finish its own cleanup. With `std`, a local call, job or `end` stuck on an actor that's gone lets go once its own actor stops, so the close goes on. Embassy without `std` still waits there until the grace runs out. On the page `on_stop` takes a callback without `Send`, an `Rc` capture is fine.

On native, `AktorClosed` and `AktorRunnerResult` are `Sync`, so a struct holding an `AktorClosed` can be borrowed across an await in a `Send` future.

Intervals go through `AktorInterval::new` and nothing else. The `From` impls into boxed interval closures are gone, pass the closure straight in. A closure in the wrong shape for its kind now says which shape the kind takes, a TokioTask interval wants `move |mut state: AktorTaskState<S>| async move { .. }` with a `Send` future.

`AktorJobError::Failed` and `Dropped` are both `Unfinished` now, so a job receipt is `Application(E)` or `Unfinished`. `AktorOwnerTask`, `LocalJob` and `AktorJobError` default `E` to `Infallible` (was `()`), so a `handle.spawn(async {})` receipt is just `AktorOwnerTask<()>`.

A `FinishBeforeEnd` job spawned while its actor is closing still doesn't run, but the close report names it now, with where it was spawned.

`AktorKind::TokioLocal(&set)` is `AktorKind::TokioLocal { executor: &set }` now. `BevyTask`, `BevyLocal` and `BrowserThread` lost their fns the same way, write the fields out.

On the page with threads, a worker error closes the app the moment the page sees it, even when nobody was calling that actor.

A runner's `latest()` gives `Err(AktorRunnerEnded)` when the runner dies with work in flight, even after you dropped the sender. It used to end with a clean `None`, as if everything went fine.

`aktor_spawn` works inside `TokioLocal` and `Local` actors. It used to compile and then panic.

An actor waiting on a call into something that's gone lets go as soon as the app starts closing, instead of sitting out its whole grace and getting blamed in the report.

`#[aktor]` fns take normal return coercions, `-> Box<dyn Display + Send> { Box::new(1u32) }` compiles now.

A local actor still runs `end` when a job's destructor panics while the jobs drain.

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
