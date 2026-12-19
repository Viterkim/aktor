# Examples / Patterns

You can call the same `#[aktor]` function through a handle or directly on the state. The native examples use the `tokio` feature.

Run the [full notes and player example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/tiny.rs) with `cargo run -p aktor --features tokio --example tiny`. It plays one frame through a runner, writes it to `tiny.db` and closes.

## Basic actor

Main is for things that stay up with your app, like your database. You start them once at boot, and every field on `AktorNew` is required so you don't accidentally skip `end`.

```rust
use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[aktor]
pub async fn insert_user(db: &Connection, name: String) -> rusqlite::Result<i64> {
    db.execute("INSERT INTO user (name) VALUES (?)", [&name])?;

    Ok(db.last_insert_rowid())
}

fn end_db(db: Connection) -> rusqlite::Result<()> {
    db.execute_batch("PRAGMA optimize")
}

let (app, _) = aktor_start(AktorSetup {
    actors: AktorNew {
        name: "users".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Try(start_db),
        end: end_db,
    },
    on_close: |report| eprintln!("{report}"),
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::End,
    },
}).await.er(())?;

let result = insert_user(&app, "Katten".into()).await;

app.close_with(result).await;
```

The first await opens the connection, then calls return the SQLite result directly. Use `start: AktorStart::Ready(async || state)` when startup can't fail.

By default 64 calls can queue before you have to wait. You can use `.capacity(n)` on `AktorNew` to change that, and `.hooks(..)` to run code on a timer or around each call.

```rust
async fn optimize(db: &mut Connection) {
    // ...
}

.hooks(AktorHooks {
    intervals: vec![AktorInterval::new(Duration::from_secs(3600), optimize)],
    ..AktorHooks::NONE
})
```

## Closing the app

Dropping `app` doesn't close anything. Once `main` returns nothing is left to wait for the saves in your `end`. So you close it yourself with `close_with`. For Ctrl+C put this before the insert so both ways out do the same thing.

```rust
let signal_app = app.clone();
tokio::spawn(async move {
    signal_app.close_with(tokio::signal::ctrl_c().await);
});
```

On quit or a crash, live runners stop first on their own grace, then main actors run `end` in reverse start order. You get one report in `on_close`, including any error you passed to `close_with`.

With `AktorProcess::End` the process ends right after `on_close`, exit code 0 for a clean close and 1 if something failed, even when `main` is stuck in a call to an actor that crashed.

Use `AktorProcess::KeepRunning` in tests or when you have work to do after the actors close.

```rust
let report = app.close_now().await;
report.into_result().er(())?;
```

Use `Kill` to cut stuck work at the actor's grace, or `Leave` to wait up to the group's hard deadline. With `End` the process dies if work is still stuck then. With `KeepRunning` you see what's still running in the report.

## Calling another query (transactions)

Pass the connection or transaction you already have instead of your own handle (calling your own handle inside a query deadlocks).

```rust
#[aktor]
pub async fn insert_users(db: &mut Connection, names: Vec<String>) -> rusqlite::Result<()> {
    let transaction = db.transaction()?;

    for name in names {
        insert_user(&transaction, name).await?;
    }

    transaction.commit()
}
```

The transaction queues once and every insert runs right inside it.

## Multiple actors

Actors that live and die together go in a tuple.

```rust
let (started, _) = aktor_start(AktorSetup {
    actors: (users_actor, archive_actor),
    on_close: |report| eprintln!("{report}"),
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    },
}).await.er(())?;

let (users, archive) = (&started.0, &started.1);

let id = insert_user(users, "Katten".into()).await.er(())?;
```

You can clone any handle to move it into another task, and `started.close_now()` stops the whole tuple.

If `archive_actor` needs `users` during startup, just take the `users` handle as a parameter in `start_archive`. Put `users_actor` first so you can still query `users` in `end` (actors close in reverse start order).

## Roles

If two actors share a state type (like two SQLite `Connection`s), you can tag one with a role so Rust stops you from mixing up their queries. Use `AktorRole { role: MainDb, actor: database_setup }` for `actors`.

```rust
pub struct MainDb;

#[aktor(role = MainDb)]
pub async fn main_count(db: &Connection) -> rusqlite::Result<u32> {
    // ...
}

let (main_db, _) = aktor_start(setup).await.er(())?;
let count = main_count(&main_db).await.er(())?;
```

## Runners (things that come and go)

A server connection can go down while your database stays up, so it fits best as a runner.

```rust
let (connection, _) = aktor_run(&app, AktorRunnerSetup {
    actors: connection_setup,
    grace: Duration::from_secs(2),
    on_close: |report| eprintln!("{report}"),
}).await.er(())?;

let message = read_message(&connection).await.er_flat().er(())?;
```

Through a runner you get `Result<_, AktorRunnerEnded>` around the result of `read_message` (`call.await??` with thiserror or anyhow).

Dropping a runner closes it and you get its own report in `on_close`. Reconnecting is just starting a new runner (if you're replacing a live one, close and await it first).

Making everything a runner because it feels safer puts `Result<_, AktorRunnerEnded>` on every call again, for failures nobody can do anything about anyway.

## Finite work

You can use `AktorWorkNew` for a capture loop that returns its recording at EOF.

```rust
let (capture, _) = aktor_run(&app, AktorRunnerSetup {
    actors: AktorWorkNew {
        name: "capture".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        work: async move || device.record_until_eof().await,
        job: AktorJob::DropAtStop,
    },
    grace: Duration::from_secs(5),
    on_close: |report| log(report),
}).await.er(())?;

let frames = capture.result().await.er(())?;
```

When the recording ends, the runner closes. You can get the recording once with `capture.result().await`. On failure you get the close report alongside `AktorRunnerError::Application(error)` for your own error or `AktorRunnerError::Ended` for an early stop.

Use `FinishBeforeEnd` to finish saving on stop, or `capture.into_owner()` if you don't need the result.

## Background work

Inside a call you can use `aktor_spawn(work, policy)` to run work alongside the actor (or `aktor_spawn_local` on a dedicated thread for `!Send` futures). Use `AktorJob::DropAtStop` for work like a refresh that can be dropped on stop, and `AktorJob::FinishBeforeEnd` for a write that has to finish before `end` closes the files. Work spawned while closing is dropped.

From outside, you can drop the `AktorOwnerTask` receipt to leave the job running, or await it for the result.

```rust
let receipt = storage.spawn(write_body(file, bytes), AktorJob::FinishBeforeEnd);
let written = receipt.await.er(())?;
```

You get `AktorJobError::Unfinished` for a job dropped on close. Put any actors the job still needs earlier in the tuple so they stay open.

You can wake a blocking device loop on stop with a guard.

```rust
let _wake = aktor_stopping().on_stop(move || waker.wake());
device.wait();
```

The callback runs when the actor stops, or right away if it's already stopping.

## Setup and cleanup errors

You can use your normal `Result` with `start`, `end`, `work` and `close_with`. Any std error works (including thiserror), and you see its sources in the report too. You can also use `ErResult` or `(E, String)`, your typed error and its report.

`anyhow::Error` isn't a std error, so map once with `.map_err(|e| { let report = format!("{e:?}"); (e, report) })`.

On startup failure you get `(AktorStartError<E>, String)`. Match `AktorStartError::Application(error)` for your own error.

To get something back at startup on native threads, Tokio tasks or browser workers, use `AktorStart::Opened` or `TryOpened`. Return `AktorReady { state, ready }` from `start` and you get `ready` alongside the handle.

## Send, push, cast and timeout

```rust
// Queue now, read reply later (dropping reply leaves it running)
let reply = insert_user(&app, "Katten".into()).send().await;
let id = reply.await?;

// Queue from sync code, even when the mailbox is full
let reply = insert_user(&app, "Bingo".into()).push();

// Send without waiting for a reply (functions returning ())
clear(&counter).cast().await;

// Timeout on a reply (if it times out, the call keeps running and you can await reply again)
let mut reply = insert_user(&app, "Katten".into()).send().await;
let id = reply.timeout(Duration::from_secs(2)).await??;
```

If an actor hangs while pushed calls keep piling up, the app closes (or just the runner).

## Latest input

For search boxes or sliders where only the newest input matters, mark the function `#[aktor(latest)]` and call `.latest()`. New inputs replace pending calls and drop unread results.

```rust
#[aktor(latest)]
async fn find_users(db: &mut Connection, text: String) -> rusqlite::Result<Vec<User>> {
    // ...
}

let (search, mut results) = find_users(&app, "kat".into()).latest();
on_text_changed(move |text| search.send(text));

while let Some(rows) = results.next().await {
    show_rows(rows?);
}
```

Store the sender in a UI struct as `find_users::Sender`, or open a session before you have the first input with `find_users::latest(&app)`. On a `TokioTask` you can use `.stored()` to get the same sender type. Dropping the sender ends the loop after the last result. Through a runner handle, the stream yields `Err(AktorRunnerEnded)` if the runner stops.

## Test responses (presets)

In tests you can swap out SQLite with `Preset`.

```rust
use aktor::testing::{Preset, drive};

let (started, _) = aktor_start(AktorSetup {
    actors: Preset::new([insert_user::handler(async |_| Ok(7))]),
    on_close: |_| {},
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    },
}).await.er_test()?;

let id = drive(&started, insert_user(&started, "Katten".into())).await?;
assert_eq!(id, 7);

started.close_now().await.into_result().er_test()?;
```

If a handler is missing or panics, `drive` fails the test with the close report instead of hanging.

Presets work right next to real actors in a tuple, and adding a handler again overrides the old one.

[App with test presets](https://github.com/Viterkim/aktor/blob/main/aktor/examples/presets.rs)

[SQLite example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/sqlite/main.rs)

[Request example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/guide.rs)

## Other executors

`TokioThread`, `StdThread`, `TokioTask` and [Web Workers](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md) support runners. Closing a browser tab can kill every worker without running `end`, so save edits when they're made.

- `TokioLocal` keeps state on a Tokio `LocalSet` (keep driving it through close)
- [`Local`](https://github.com/Viterkim/aktor/blob/main/integrations/wasm/README.md) runs on the spawner and clock you supply
- `BrowserLocal` runs on the page's event loop, even for runners
- `BrowserThread` shares Wasm memory across threads (inputs must be `Send`)
- [`EmbassyLocal`](https://github.com/Viterkim/aktor/blob/main/integrations/embassy/README.md) runs on the board's local executor
- With `EmbassyCrossCore` you can call the actor from another core over a shared queue
- `BevyLocal` runs on the local Bevy executor and `BevyTask` on a Bevy task pool
- With `Custom` you can use your own loop. Start with `local::serve` (a plain `while let` over the inbox never gives the executor a turn)

For `Local`, `Custom`, `EmbassyLocal` and `EmbassyCrossCore` put the spawner on the setup with `grace: AktorLocalGrace { duration, spawn }`.

Local handles return what the function declares too. Only the cross core ones, `BrowserThread` and `EmbassyCrossCore`, wrap the output in a delivery result.

## Slots

When you're drawing video, you want the newest frame. There's no point drawing the 10 you missed while you were busy.

```rust
let (mut slot, mut newest) = aktor_slot::<Frame>();
let old = slot.send(frame);
```

You can send without waiting and get the unread frame back in `old` so you can pick where to drop it. With the reader gone, `slot.is_finished()` is true and you get back the frame you just sent.

Use `newest.take()` to pick up a frame if there's one, or `newest.next().await` to wait for it. On a native thread or a `Blocking` worker you can block with `newest.wait()`. Both waits return `None` after the last frame when the sender is gone, or when you stop the worker.

For things that pile up between reads, like how far you scrolled, you can use `scroll.change(|total| *total.get_or_insert(0) += delta)`.

### Waiting on several slots

You can share a bell. Dropping a sender rings it too, so check `is_finished()` to know when you're done. You only get `false` from `bell.next().await` or `bell.wait()` when you stop the worker.

```rust
let mut bell = AktorBell::new();
let (camera, mut frames) = aktor_slot_with::<Frame>(&bell);
let (window, mut sizes) = aktor_slot_with::<Size>(&bell);

start_camera(camera);
watch_window(window);

while bell.next().await {
    if let Some(size) = sizes.take() {
        resize(size);
    }

    if let Some(frame) = frames.take() {
        draw(frame);
    }

    if frames.is_finished() && sizes.is_finished() {
        break;
    }
}
```

For your own queue, call `ring()` on a `bell.ringer()` after queuing something and when you drop the last sender. You can also use `Waker::from(bell.ringer())` to poll a future.

With a deadline, use `wait_for(duration)` or `next_for(duration).await` on either the slot reader or the bell. You get `AktorWait::Ready(frame)` (`Ready(())` for the bell), `TimedOut` or `Stopped`. Pass `Duration::MAX` to wait without a timer.

You can block with `std` or `wasm_threads`. On the page and in `EventLoop` use `next().await` because blocking throws a JS exception. For async timeouts you need `tokio`, `std_thread`, the browser or Embassy.

If a native sound callback sends to your slot or rings your bell, use `wait()` or `wait_for()` on the other end because waking an async task can run executor code in the callback.

With `no_std` you need a critical section that covers all the cores using the slot. Without a clock you can still await `next()`.

## Browser threads without an actor

You can run a loop on a Web Worker with the same [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md) (`wasm_threads`). Start a drawing worker from the page with `EventLoop`. Chromium can refuse animation frames in a nested worker.

```rust
struct PaintView {
    canvas: HtmlCanvasElement,
    painter: AktorThreadOwner,
}

let painter = aktor_browser_thread(AktorBrowserThread {
    name: "painter".into(),
    hand_over: (offscreen, port),
    body: AktorThreadBody::EventLoop(async |(canvas, port), _| {
        paint_loop(canvas, port).await
    }),
    on_result: |result| {
        if let Err((_, report)) = result {
            show_error(&report);
        }
    },
}).er(())?;

let view = PaintView { canvas, painter };
```

Keep the `AktorThreadOwner` in the view. Dropping it asks the worker to stop, so with `let _ =` you'd stop it right away. If you need the view in `on_result`, use a `Weak` or you'll keep it alive with its own callback.

Hand over an `OffscreenCanvas` and a `MessagePort` and you get those types in the worker too. Use `(port,)` for just the port and `()` for nothing.

In `paint_loop` we draw inside the animation callback. If you `.await` the frame and draw afterwards, Chromium can show it a whole refresh late.

```rust
let (frames, mut newest) = aktor_slot::<Frame>();
aktor_browser_thread_tied(decoder(port, frames)).er(())?;

aktor_browser_frames(move |time| {
    if let Some(frame) = newest.take() {
        paint(&canvas, frame, time);
    }
})
.await;
```

When you stop the thread, `aktor_browser_frames` returns and `aktor_browser_sleep(interval).await` gives you `AktorThreadState::Stopping`. You can also await `stop.stopped()`. Between chunks of work, `aktor_browser_yield().await` gives the browser a turn and tells you the same.

You can start another thread from the page or an `EventLoop` worker. Your `on_result` runs where you started the thread, even after dropping the owner. Inside an aktor `EventLoop` worker, `aktor_browser_thread_tied` gives you `Ok(())` instead of an owner, so the decoder runs as long as the painter. On the page or in `Blocking` it fails before handing anything over.

Returning from `paint_loop` requests a stop for the decoder too. You get `Ok(())` back on the page once both have stopped. You get errors right away (`AktorThreadError::Application(error)` for your own error or `Failed` for a crash).

Nothing stops a tied decoder before `paint_loop` returns, so use `aktor_browser_thread` and keep the owner when the painter has to stop it earlier. A stop request won't interrupt an `.await` either. A decoder stuck in one keeps both workers open forever, so race a wait like that against `stop.stopped()`.

To wait for both, use `view.painter.close_now().await`. From JS you can await `js_sys::Promise::from(view.painter.close_now())`. It resolves once both have closed, even after a failure, because the error went to `on_result`.

In `AktorThreadBody::Blocking(|handed, stop| ...)` use `while bell.wait()` or check `stop.is_stopping()`. With your own `Atomics.wait` you still need something to wake you up.

A panic in shared Wasm memory is a trap and can leave a lock locked forever. Reload the page.

## Audio in the browser

In an `AudioWorklet` you can keep playing sound while the page is busy. With the same `wasm_threads` build you can play samples straight from a worker's ring buffer.

Create or resume the `AudioContext` in the click handler for Play or the browser can keep it silent.

```rust
let room = AktorBell::new();
let (writer, mut samples) = aktor_samples(2_400, 2, &room);
let decoder = start_decoder(writer, room)?;

let player: AktorAudioWorkletOwner = aktor_browser_audio_worklet(AktorBrowserAudioWorklet {
    name: "voices".into(),
    context: &context,
    input_channels: 0,
    output_channels: 2,
    start: move |_| {
        move |_: &[f32], output: &mut [f32], _frame: u64| {
            let block = samples.read(output);

            if block.missing != 0 {
                gaps.fetch_add(block.missing, Ordering::Relaxed);
            }
        }
    },
    on_result: |result| {
        if let Err((_, report)) = result {
            show_error(&report);
        }
    },
}).await.er_report()?;

player.node.connect_with_audio_node(&context.destination())?;
```

Keep both owners while you play. Dropping `player` or calling `player.close_now()` stops just that player. You can wait for it to disconnect with `player.wait_until_closed().await`. Closing the context stops all the players on it.

A crashed decoder leaves you with silence, so check its own `on_result` too.

In `start` you get the sample rate. In the callback you get interleaved samples (left, right, left, right) and the context's frame number for the first frame in the block.

With nothing connected the input is empty. The output starts at zero so the rest is silent when you run out of samples.

The callback has to be `Send` because it's dropped on the page. You have about 3 ms for 128 frames at 48 kHz. Never wait, allocate, free memory or take a lock in the callback.

### How much to queue

`aktor_samples` works natively too. In a `Blocking` decoder or on a native thread you can wait before the first push. The bell has rung already because there's room.

```rust
fn play_song(mut writer: AktorSampleWriter, mut room: AktorBell, mut rest: &[f32]) {
    while !rest.is_empty() && room.wait() && !writer.is_finished() {
        rest = writer.push(rest);
    }
}
```

Each time you push you get back the slice that didn't fit. A partial stereo frame stays in the buffer until you push the other channel.

Filling those 2,400 frames adds 50 ms of delay at 48 kHz. For a call, keep enough queued for at least one device request. Queue a little more if you see `block.missing` while there's sound to play. Both `queued()` and `block.missing` count frames, even in stereo.

An empty read won't wake the decoder. Give the packet sender a `room.ringer()` and call `ring()` after queuing a packet.

When you change speakers, call `writer.clear()` and throw away the unsent samples in `rest` too. A block already being copied can finish. You get `block.cut` at the change so you can fade. A cut doesn't count as missing sound.

For a mic you can put the writer in the callback and wait on the bell in the encoder.

### Settings and meters

```rust
let (mut volume, mut gains) = aktor_audio_settings::<Vec<f32>>();
let (mut levels, mut meter) = aktor_slot::<f32>();

// On the page
volume.send(vec![0.5, 0.8]);

// In the callback
if let Some(gains) = gains.borrow() {
    apply_gains(output, gains);
}

levels.send(peak(output));
```

You get the same settings on every block until someone sends new ones. The old ones go back to the writer to be dropped.

For the meter you can use an ordinary slot because the old `f32` you get back from `send` has nothing to free. On the page you can wait for `meter.next().await`.

## Links

[Good and bad](https://github.com/Viterkim/aktor/blob/main/aktor/docs/good-and-bad.md)

[The same SQLite query with tokio-rusqlite and Aktor](https://github.com/Viterkim/aktor/blob/main/aktor/docs/compare-libs.md)

[Remote services](https://github.com/Viterkim/aktor/blob/main/aktor-remote/README.md)

[Performance](https://github.com/Viterkim/aktor/blob/main/aktor/docs/performance.md)

[Changelog](https://github.com/Viterkim/aktor/blob/main/changelog.md)
