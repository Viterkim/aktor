# Examples / Patterns

You can call the same `#[aktor]` function through a handle or directly on the state. The native examples use the `tokio` feature.

Run the [full notes and player example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/tiny.rs) with `cargo run -p aktor --features tokio --example tiny`. It plays one frame through a runner, writes it to `tiny.db` and closes.

## Calling your functions

Write a function on the thing your actor owns, here a SQLite connection, and put `#[aktor]` on it.

```rust
#[aktor]
pub async fn insert_user(db: &Connection, name: String) -> rusqlite::Result<i64> {
    db.execute("INSERT INTO user (name) VALUES (?)", [&name])?;

    Ok(db.last_insert_rowid())
}

#[aktor]
pub async fn count_users(db: &Connection) -> rusqlite::Result<i64> {
    db.query_row("SELECT COUNT(*) FROM user", [], |row| row.get(0))
}
```

```rust
let id = insert_user(&app.users, "Katten".into()).await?;
let count = count_users(&app.users).await?;
```

It's a normal call, pass the handle and it runs on the actor, pass a connection or transaction and it runs right there. You can call it from anywhere you have the handle, and you get back what the function returns. Handles are cheap to clone, so you can move them into other tasks.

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

## Push

From a sync callback you can queue the call now and await the reply later.

```rust
let reply = insert_user(&app, "Katten".into()).push();

let id = reply.await?;
```

Dropping the reply leaves the call running. With `let mut reply` you can use `tokio::time::timeout(duration, &mut reply).await` and still await the reply after a timeout. In the browser use `select!` with `&mut reply` and `aktor_browser_sleep(duration)`.

`.push()` queues even when the mailbox is full. If an actor hangs while pushed calls keep piling up, the app closes (or just the runner). To keep at most `n` calls in flight, use `.buffered(n)` on a stream of `call.into_future()`.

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

## Background work

Inside a call you can use `aktor_spawn(work, policy)` to run work alongside the actor (or `aktor_spawn_local` on a dedicated thread for `!Send` futures). Use `AktorJob::DropAtStop` for work like a refresh that can be dropped on stop, and `AktorJob::FinishBeforeEnd` for a write that has to finish before `end` closes the files. Work spawned while closing is dropped, and for a `FinishBeforeEnd` that came too late you get that in the report. From outside you only get it from the receipt.

From outside, you can drop the `AktorOwnerTask` receipt to leave the job running, or await it for the result.

```rust
let receipt = storage.spawn(write_body(file, bytes), AktorJob::FinishBeforeEnd);
let written = receipt.await.er(())?;
```

You get `AktorJobError::Unfinished` for a job dropped on close. Start any actors the job still needs before this one so they stay open.

You can wake a blocking device loop on stop with a guard.

```rust
let _wake = aktor_stopping().on_stop(move || waker.wake());
device.wait();
```

The callback runs when the actor stops, or right away if it's already stopping.

## Runners (things that come and go)

A server connection can go down while your database stays up, so it fits best as a runner.

```rust
let connection = aktor_runner(&app, AktorRunnerSetup {
    start: async |runner| runner.start(connection_actor, ()).await,
    grace: Duration::from_secs(2),
    on_close: |report| eprintln!("{report}"),
}).await.er(())?;

while let Ok(message) = read_message(&connection).await {
    show(message.er(())?);
}
```

Through a runner you get `Result<_, AktorRunnerEnded>` around the result of `read_message`, so the loop ends when the connection does.

It starts just like main, with several actors you pass a function that gets `&AktorRunnerStarting`. Keep what you get back in a struct as `AktorRunner<Server>`, where `Server` is what your function returned, and a thread actor like the connection above as `AktorRunnerOf<Connection>`.

Dropping a runner closes it and you get its own report in `on_close`. Reconnecting is just starting a new runner (if you're replacing a live one, close and await it first).

Making everything a runner because it feels safer puts `Result<_, AktorRunnerEnded>` on every call again, for failures nobody can do anything about anyway.

## Finite work

You can use `AktorWorkNew` for a capture loop that returns its recording at EOF.

```rust
let recording = AktorWorkNew {
    name: "capture".into(),
    kind: AktorKind::TokioThread(AktorStuck::Kill),
    work: async move || device.record_until_eof().await,
    job: AktorJob::DropAtStop,
};
let capture = aktor_runner(&app, AktorRunnerSetup {
    start: async |runner| runner.start(recording, ()).await,
    grace: Duration::from_secs(5),
    on_close: |report| log(report),
}).await.er(())?;

let frames = capture.result().await.er(())?;
```

Wait for `result()` outside `boot`. It waits for the runner to close, and even a recording that finished early keeps the runner open until `boot` returns. You can take the recording once. On failure you get the close report alongside `AktorRunnerError::Application(error)` for your own error or `AktorRunnerError::Ended` for an early stop.

Use `FinishBeforeEnd` to finish saving on stop.

## Slots

When you're drawing video, you want the newest frame. There's no point drawing the 10 you missed while you were busy.

```rust
let (mut slot, mut newest) = aktor_slot::<Frame>();
let old = slot.send(frame);
```

You can send without waiting and get the unread frame back in `old` so you can pick where to drop it. With the reader gone, `slot.is_finished()` is true and you get back the frame you just sent.

Use `newest.take()` to pick up a frame if there's one, or `newest.next().await` to wait for it. On a native thread or a `Blocking` worker you can block with `newest.wait()`. Blocking on the page or in `EventLoop` throws a JS exception. Both waits return `None` after the last frame when the sender is gone, or when you stop the worker.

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

For a timeout use `wait_for(duration)` or `next_for(duration).await` on the reader or bell. You get `AktorWait::Ready(frame)` (`Ready(())` for the bell), `TimedOut` or `Stopped`. Pass `Duration::MAX` to wait without a timer. Async timeouts need `tokio`, `std_thread`, the browser or Embassy.

If a native sound callback sends to your slot or rings your bell, use `wait()` or `wait_for()` on the other end because waking an async task can run executor code in the callback.

With `no_std` you need a critical section that covers all the cores using the slot. Without a clock you can still await `next()`.

## Test responses (presets)

In tests you can swap out SQLite with `Preset`.

```rust
use aktor::testing::{Preset, drive};

let users = Preset::new([insert_user::handler(async |_| Ok(7))]);
let app = aktor_main(AktorMainSetup {
    start: async |app| app.start(users, ()).await,
    on_close: |_| {},
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    },
}).await.er_test()?;

let id = drive(&app, insert_user(&app, "Katten".into())).await?;
assert_eq!(id, 7);

app.close_now().await.into_result().er_test()?;
```

If a handler is missing or panics, `drive` fails the test with the close report instead of hanging.

Presets work right next to real actors, and adding a handler again overrides the old one.

[App with test presets](https://github.com/Viterkim/aktor/blob/main/aktor/examples/presets.rs)

[SQLite example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/sqlite/main.rs)

[Request example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/guide.rs)

## Starting your app

Main is for things that stay up with your app, like your database. You start them once at boot, and every field on `AktorNew` is required so you don't accidentally skip `end`.

```rust
use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

fn end_db(db: Connection) -> rusqlite::Result<()> {
    db.execute_batch("PRAGMA optimize")
}

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorMainStarting) -> ErResult<Aktor<Connection>, BootErr> {
    let users = AktorNew {
        name: "users".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Try(start_db),
        end: end_db,
    };
    app.start(users, ()).await.er(())
}

let app = aktor_main(AktorMainSetup {
    start: boot,
    on_close: |report| eprintln!("{report}"),
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::End,
    },
}).await.er(())?;
```

You get back what `boot` returns, here the database. Calls on `app` return the SQLite result directly. Use `start: AktorStart::Ready(async || state)` when startup can't fail, then `app.start` gives you the handle without a `Result`.

Use `.capacity(n)` on `AktorNew` to change the queue size (64 by default) and `.hooks(..)` to run code on a timer or around each call.

```rust
async fn optimize(db: &mut Connection) {
    // ...
}

.hooks(AktorHooks {
    intervals: vec![AktorInterval::new(Duration::from_secs(3600), optimize)],
    ..AktorHooks::NONE
})
```

## Multiple actors

You start them one at a time and return the ones you want to call.

```rust
#[derive(Clone)]
struct App {
    users: Aktor<Connection>,
    archive: Aktor<Archive>,
}

#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorMainStarting) -> ErResult<App, BootErr> {
    let users = app.start(users_actor(), ()).await.er("open the users")?;
    let archive = app.start(archive_actor(), &users).await.er("open the archive")?;

    Ok(App { users, archive })
}

let app = aktor_main(AktorMainSetup { start: boot, on_close, grace }).await.er(())?;

let id = insert_user(&app.users, "Katten".into()).await.er(())?;
```

The second argument is what an actor needs, `()`, `&users` or `(&users, &files)`. You get the handle as a parameter in its own start, like `async fn start_archive(users: Aktor<Connection>)`. It can still query `users` in `end` too, because actors close in reverse start order.

It's your own function, so you can run the migrations between two starts. With a `?` in there everything that's up closes before you get the error back.

Derive `Clone` on `App` so you can clone the whole app for a Ctrl+C handler.

A helper that returns one actor is `impl AktorDefinition<Aktor<Connection>>`, or `impl AktorTryDefinition<Aktor<Connection>, rusqlite::Error>` when its start can fail. When a helper starts more than one, let it take `app`.

```rust
async fn start_storage(app: &AktorMainStarting) -> ErResult<Storage, StorageErr> {
    let users = app.start(users_actor(), ()).await.er(())?;
    let files = app.start(files_actor(), &users).await.er(())?;

    Ok(Storage { users, files })
}
```

## Roles

If two actors share a state type (like two SQLite `Connection`s), you can tag one with a role so Rust stops you from mixing up their queries.

```rust
pub struct MainDb;

#[aktor(role = MainDb)]
pub async fn main_count(db: &Connection) -> rusqlite::Result<u32> {
    // ...
}

let main_db = AktorRole { role: MainDb, actor: database };
let main_db = app.start(main_db, ()).await.er(())?;

let count = main_count(&main_db).await.er(())?;
```

## Setup and cleanup errors

You can use your normal `Result` with `start`, `end`, `work` and `close_with`. Any std error works (including thiserror), and so does anyhow. You see its sources in the report too. You can also use `ErResult` or `(E, String)`, your typed error and its report.

Without er, a `boot` that starts one actor can return the pair directly.

```rust
async fn boot(app: &AktorMainStarting) -> Result<Aktor<Connection>, (rusqlite::Error, String)> {
    app.start(users_actor(), ()).await
}
```

On startup failure `aktor_main` gives you `(AktorStartError<E>, String)`, the error and its report. You can log the report and pass the error on.

```rust
let app = aktor_main(setup).await.map_err(|(err, report)| {
    tracing::error!("{report}");
    err
})?;
```

Match `AktorStartError::Application(error)` for what your `boot` returned. You get `Failed` when an actor crashed while you were still starting, and the report says which one. Inside `boot` a failed start gives you the actor's own error as `(OpenErr, String)`.

To get something back at startup on native threads, Tokio tasks or browser workers, use `AktorStart::Opened` or `TryOpened`. Return `AktorReady { state, ready }` from `start` and you get `(handle, ready)`. For a worker, start `worker.opened()` on the page.

## Closing the app

Dropping `app` doesn't close anything. Calling `close_with` starts the close right away, so the Ctrl+C handler can just call it and return. In `main` always await it or the process can exit halfway through a save.

Put this right after `aktor_main` so both ways out do the same thing.

```rust
let signal_app = app.clone();
tokio::spawn(async move {
    signal_app.close_with(tokio::signal::ctrl_c().await);
});
```

On quit or a crash, live runners stop first on their own grace, then main actors run `end` in reverse start order. You get one report in `on_close`, including any error you passed to `close_with`.

Quitting ends your runners and jobs too, so whatever you're waiting for gets `AktorRunnerEnded`, `AktorRunnerError::Ended` or `AktorJobError::Unfinished`. Return `Ok` for those, if they get up to `close_with` a normal Ctrl+C exits with 1.

If the database crashed, a call to it from `end` will never return. Put a timeout around just that call so you still have time to save your settings before the actor runs out of grace.

With `AktorProcess::End` the process ends right after `on_close`, exit code 0 for a clean close and 1 if something failed, even when `main` is stuck in a call to an actor that crashed.

Use `AktorProcess::KeepRunning` in tests or when you have work to do after the actors close. A call to main after that waits forever, and you get a line on stderr that says which one.

```rust
let report = app.close_now().await;
report.into_result().er(())?;
```

Use `Kill` to cut stuck work at the actor's grace, or `Leave` to wait up to the group's hard deadline. With `End` the process dies if work is still stuck then. With `KeepRunning` you see what's still running in the report.

## Other executors

`TokioThread`, `StdThread`, `TokioTask` and [Web Workers](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md) support runners. Closing a browser tab can kill every worker without running `end`, so save edits when they're made.

- `TokioLocal` keeps state on a Tokio `LocalSet` (keep driving it through close)
- [`Local`](https://github.com/Viterkim/aktor/blob/main/integrations/wasm/README.md) runs on the clock and spawner you supply
- `BrowserLocal` runs on the page's event loop, even for runners
- `BrowserThread` shares Wasm memory across threads (inputs must be `Send`)
- [`EmbassyLocal`](https://github.com/Viterkim/aktor/blob/main/integrations/embassy/README.md) runs on the board's local executor
- With `EmbassyCrossCore` you can call the actor from another core over a shared queue
- `BevyLocal` runs on the local Bevy executor and `BevyTask` on a Bevy task pool. Keep ticking the pools yourself while the app starts and closes, Bevy only does it between the first and the last frame
- With `Custom` you can use your own loop. Start with `local::serve` (a plain `while let` over the inbox never gives the executor a turn)

For `Local`, `Custom`, `EmbassyLocal` and `EmbassyCrossCore` use `AktorLocalMainSetup`, where you also give it a `clock` and a `spawn`. They all run in one future, so you only say it once.

With the `local` and `tokio` features you can run your own loop on a `LocalSet`. Pin `serve` once outside the loop so a tick can't cancel a running call.

```rust
async fn monitor(inbox: AktorInbox<'_, Meter>) {
    let mut serving = pin!(local::serve(inbox));
    let mut tick = interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = &mut serving => break,
            _ = tick.tick() => println!("still here"),
        }
    }
}

let meter = AktorNew {
    name: "meter".into(),
    kind: AktorKind::Custom(monitor),
    start: AktorStart::Ready(async || Meter(0)),
    end: (),
};
let app = aktor_main(AktorLocalMainSetup {
    clock: local::clock::Tokio,
    spawn: |driver| {
        spawn_local(driver);
    },
    start: async |app| app.start(meter, ()).await,
    on_close: |report| eprintln!("{report}"),
    grace: Duration::from_secs(5),
}).await.er(())?;
```

Local handles return what the function declares too. Only the cross core ones, `BrowserThread` and `EmbassyCrossCore`, wrap the output in a delivery result.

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

Calling `view.painter.close_now()` ends the frame loop. Because we started the decoder with `aktor_browser_thread_tied` inside the painter's `EventLoop`, the painter asks the decoder to stop when `paint_loop` returns. To stop the decoder earlier, start it with `aktor_browser_thread` and keep its owner.

A decoder stuck in an `.await` can keep both workers open forever. Wait with `stop.until_stopped(port_message).await` instead, you get `None` when it's time to stop. Between chunks of work, `aktor_browser_yield().await` gives the browser a turn and returns `AktorThreadState::Stopping` on stop, just like `aktor_browser_sleep(interval).await`.

`on_result` runs where you started the thread, even after you drop the owner. You get `Ok(())` once both workers stop. Errors arrive right away (`AktorThreadError::Application(error)` for your own error or `Failed` for a crash). To wait for both workers to close, use `view.painter.close_now().await` or await `js_sys::Promise::from(view.painter.close_now())` in JS.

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

Keep both owners while you play. A crashed decoder leaves you with silence, so check its own `on_result` too. Dropping `player` stops just that player. Use `player.close_now().await` to wait for it to disconnect. Closing the context stops all its players.

`start` gets the sample rate. The callback gets interleaved samples (left, right, left, right) and the context's frame number for the first frame in the block. With nothing connected the input is empty. The output starts at zero so the rest is silent when you run out of samples.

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

`push` gives you back the slice that didn't fit. A partial stereo frame stays in the buffer until you push the other channel.

Filling those 2,400 frames adds 50 ms of delay at 48 kHz. For a call, queue at least one device request and a little more if you see `block.missing` while there's sound to play. Both `queued()` and `block.missing` count frames, even in stereo.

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
