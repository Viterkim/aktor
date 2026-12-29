# Examples / Patterns

Native examples use `use aktor::*;` and the `tokio` feature. See the [README](https://github.com/Viterkim/aktor#readme) for a whole program or run the [notes and player example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/tiny.rs) with `cargo run -p aktor --features tokio --example tiny`.

## Calling your functions

Put `#[aktor]` on your query and pass the [database handle](#starting-your-app) to run it on the actor. Returning `Err` only fails that query.

```rust
#[aktor]
pub fn insert_user(db: &Connection, name: String) -> rusqlite::Result<i64> {
    db.execute("INSERT INTO user (name) VALUES (?)", [&name])?;

    Ok(db.last_insert_rowid())
}

let id = insert_user(&app, "Katten".into()).await?;
```

Handles are cheap to clone. Use `.into_future()` to move the call into `tokio::spawn` without borrowing `app`.

```rust
tokio::spawn(insert_user(&app, "Katten".into()).into_future());
```

## Calling another query (transactions)

Just pass the transaction. Don't call your own handle or you'll queue behind yourself and deadlock.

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

## Push

In a sync callback you can queue the call now and await the reply later.

```rust
let reply = insert_user(&app, "Katten".into()).push();

let id = reply.await?;
```

Pushed calls run in order even if you drop the replies. In a draw loop use `let mut reply` and check `reply.try_take()` each frame.

`.push()` ignores capacity and can overtake a call waiting for room. If more than 64 pushed calls (or your capacity if higher) sit without progress for the grace period, the next push closes the app or runner. `Wait` lets them pile up forever.

## Timeout

The 3 seconds include the time in the queue.

```rust
let result = timeout(Duration::from_secs(3), kick(&lobby, peer)).await;
```

The timeout drops `kick`, cancelling it if it's queued. If it already started you just lose the reply. Use `.push()` to leave it queued.

## Latest input

```rust
#[aktor]
fn find_users(db: &mut Connection, text: String) -> rusqlite::Result<Vec<User>> {
    // ...
}

let (search, mut results) = find_users(&app, "kat".into()).latest();
on_text_changed(move |text| search.send(text));

while let Some(rows) = results.next().await {
    show_rows(rows?);
}
```

Each `send` replaces any pending input and discards the unread result. If you don't want to search for `"kat"` right away use `find_users::latest(&app)`.

Store `search` as `AktorLatestOf<find_users>` (use `search.stored()` for an empty search on `TokioTask`).

Drop all senders and the loop ends with the last result. Through a runner you get `Err(AktorRunnerEnded)` if it stops.

## Saving

If you only save on quit you can just [start a thread](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#save). To save edits as you go, use `turn` to check what changed (runs on startup and after each call).

Start the disk actor first so it closes last and put the sender from `save::latest(&disk)` in `lobby.disk`.

```rust
#[aktor]
fn ban(lobby: &mut Lobby, name: String) {
    lobby.saved.bans.insert(name);
}

fn settle(lobby: &mut Lobby) -> AktorNext {
    if lobby.saved != lobby.sent {
        lobby.sent = lobby.saved.clone();
        lobby.revision += 1;
        lobby.disk.send(lobby.revision, lobby.saved.clone());
    }

    AktorNext::AfterCall
}

let lobby = AktorNew { .. }.hooks(AktorHooks {
    turn: Some(settle),
    ..AktorHooks::NONE
});
```

`.latest()` can discard write errors. The [lobby example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/lobby.rs) sends the saved revision or error back through a [slot](#slots) so we can wait for the save before giving the player a new key.

Return `AktorNext::At(time)` to retry between calls (always returning a past time keeps a core busy).

A panic skips `turn` so send any remaining edits in the lobby's `end`. The disk actor can retry the last write in its `end`. Crashes and timeouts show up in the close report.

## Background work

Use `.spawn()` on the handle to run a job alongside the actor's calls. You get an [`AktorAnswer`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#result) (`AktorLocalAnswer` on a local actor).

```rust
let save = storage.spawn(write_body(file, bytes), AktorAtStop::MustFinish);
let written = save.await.er(())?;
```

The actor waits for this write before `end` even if you drop the answer. You can start a `MustFinish` job in `end` itself. After that you risk `AktorWentError::NeverRan`.

`save.await` gives you the write error, or `on_failure` gets it if you drop the answer. During shutdown a failed `MustFinish` ends up in the [close report](#on_close-and-on_failure) either way.

Inside a call you can start a job without an answer. A refresh can stop as soon as you quit.

```rust
aktor_spawn(refresh(client), AktorAtStop::CanBeCut, AktorIfItEnds::OwnerGoesOn);
```

If refresh fails, `on_failure` gets the error. The other options, [`OwnerCloses` and `OwnerFails`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#stops-and-if_it_ends), close the app or runner when the job ends on its own.

Use `aktor_spawn_local` on a dedicated thread if the future isn't `Send`. Start any actors the job needs first so it can call them during shutdown.

If you have a blocking device loop, you can wake it on stop with a guard.

```rust
let _wake = aktor_stopping().on_stop(move || waker.wake());
device.wait();
```

The callback runs immediately if you're already stopping.

## Runners

```rust
let connection = aktor_runner(&app, AktorRunnerSetup {
    start: async |runner| runner.start(connection_actor, ()).await,
    on_close: AktorOnClose::ToApp,
}).await.er(())?;

// Err(AktorRunnerEnded) ends the loop. The inner Result is from read_message.
while let Ok(message) = read_message(&connection).await {
    show(message.er(())?);
}
```

Use `.await??` (or `.await.er_flat().er(())?` with er) to return on either error.

Drop `connection` to close the runner (same time limit as the app). To wait for cleanup use `connection.close_now().await`.

- `AktorOnClose::ToApp` sends failures to the app's `on_failure`.
- `Return` lets you take the report with `closed().await` or `close_now().await`. If you drop the runner and all pending waits without reading it, failures go to `on_failure`.
- `Tell(Box::new(|closed| ..))` calls your function with the report.

### In a struct

```rust
struct Client {
    connection: AktorRunnerOf<Connection>,
    lobby: AktorRunner<AktorInRunner<AktorOnTask<Lobby>>>,
}
```

Share the runner with `Arc`. Cloning the inner handle won't keep the runner alive.

### Several actors

A crash in either actor closes the whole `AktorRunner<Server>`.

```rust
struct Server {
    database: AktorInRunner<Aktor<Connection>>,
    lobby: AktorInRunner<Aktor<Lobby>>,
}

async fn start_server(runner: &AktorRunnerStarting) -> ErResult<Server, ServerErr> {
    let database = runner.start(database_actor(), ()).await.er(())?;
    let lobby = runner.start(lobby_actor(), &database).await.er(())?;

    Ok(Server { database, lobby })
}
```

The lobby can use a plain `Aktor<Connection>`. `runner.start` only accepts handles from this runner so move a clone into the `start` closure if you need the app's database.

### A task next to an actor

Inside `start_server` you can give the HTTP server a plain handle.

```rust
let inside = runner.inside(&database);
aktor_task(runner, http_setup, async move |stop| serve_http(inside, stop).await, |_| {});
```

Don't let `inside` out of the runner! Calling it when the runner's closed panics.

Use `MustFinish` to serve the last requests and `OwnerFails` if the server should never exit by itself.

If you don't need actors just use [`aktor_empty_runner`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#several-that-stop-together).

## Slots

Use a slot to pick up the newest frame and skip the 10 you missed.

```rust
let (mut slot, mut newest) = aktor_slot::<Frame>();
let old = slot.send(frame);
```

`send` returns the unread frame so you decide where to drop it. If the reader's gone (`slot.is_finished()`) you get your own frame back.

- `newest.take()` returns `Some(frame)` or `None` right away.
- `newest.next().await` or `newest.wait()` on a thread returns `AktorWait::Ready(frame)`, `WriterGone` when the writer's gone and the slot's empty, or `Stopped` on stop.

To add up the scrolling between reads use `scroll.change(|total| *total.get_or_insert(0) += delta)`.

### Waiting on several slots

Share a bell to wake up when either slot changes. A writer rings it on drop so check `is_finished()` on both readers. `bell.next().await` returns `false` on stop.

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

In your own queue use `bell.ringer()` and call `ring()` on each send and when the last sender drops.

`wait_for(duration)` and `next_for(duration).await` return `AktorRang::Yes`, `TimedOut` or `Stopped`. If you're pacing frames use `wait_until(next)` with an `AktorInstant` so the time you spend drawing doesn't add up.

When a native sound callback sends to a slot or rings a bell use `wait()` or `wait_for()` on the other end. Waking an async task can run executor code in the callback.

## Test responses (presets)

Enable `testing` to give `insert_user` an answer without opening SQLite.

```rust
use aktor::testing::{Preset, drive};

let users = Preset::new([insert_user::handler(async |_| Ok(7))]);
let app = aktor_main(AktorMainSetup {
    start: async |app| app.start(users, ()).await,
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|_| {}),
    grace: AktorLimit::For(Duration::from_secs(5)),
    process: AktorProcess::KeepRunning,
}).await.er_test()?;

let id = drive(&app, insert_user(&app, "Katten".into())).await?;
assert_eq!(id, 7);

app.close_now().await.er_test()?;
```

If a handler is missing or panics, `drive` fails the test with the close report.

To mix presets and real actors use a `type Database` with `#[cfg(test)]` to switch from `Aktor<Connection>` to `Mock<Connection>`.

[App with test presets](https://github.com/Viterkim/aktor/blob/main/aktor/examples/presets.rs)

[SQLite example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/sqlite/main.rs)

[Request example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/guide.rs)

## Starting your app

```rust
use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorMainStarting) -> ErResult<Aktor<Connection>, BootErr> {
    let users = AktorNew {
        name: "users".into(),
        kind: AktorKind::TokioThread,
        // `Ready(async || state)` when it can't fail, then `app.start` needs no `?`.
        start: AktorStart::Try(start_db),
        // Use () if there's nothing to clean up.
        end: |db: Connection| db.execute_batch("PRAGMA optimize"),
    };
    app.start(users, ()).await.er(())
}

async fn start_db() -> rusqlite::Result<Connection> {
    let db = Connection::open("users.db")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS user(name TEXT)")?;

    Ok(db)
}

let setup = AktorMainSetup {
    start: boot,
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
    // 5 seconds for the whole shutdown
    grace: AktorLimit::For(Duration::from_secs(5)),
    process: AktorProcess::Exit,
};
let app = aktor_main(setup).await.er(())?;

let inserted = insert_user(&app, "Katten".into()).await;
app.close_with(inserted).await.er(())?;
```

`app` is an `AktorMain<Aktor<Connection>>` so we can use the database and [close the app](#closing-the-app) with the same handle. A `?` on the insert would skip the close on error.

For [threads and tasks](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md) and runners without main actors use `aktor_app`.

### Multiple actors

Start the database first so the archive can use it in `end`.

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

    migrate(&users).await.er("migrate")?;

    // For several dependencies pass a tuple like (&users, &files).
    let archive = app.start(archive_actor(), &users).await;

    Ok(App { users, archive })
}

async fn start_archive(users: Aktor<Connection>) -> Archive {
    // ...
}
```

Now it's `insert_user(&app.users, name).await` on an `AktorMain<App>`.

### In a function

```rust
fn cache_actor() -> impl AktorDefinition<Aktor<Cache>> { .. }

fn users_actor() -> impl AktorTryDefinition<Aktor<Connection>, rusqlite::Error> { .. }

fn archive_actor() -> impl AktorDefinition<Aktor<Archive>, Aktor<Connection>> { .. }
```

### Queue size and hooks

```rust
let users = AktorNew { .. }
    .capacity(128) // Defaults to 64
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(Duration::from_secs(3600), optimize)],
        after_each: Some(Box::new(|_, operation| println!("{} is done", operation.name))),
        ..AktorHooks::NONE
    });
```

`optimize` is an `async fn` taking `&mut Connection`. For `turn` see [Saving](#saving).

### Without async

You only need `std_thread` if you use `AktorKind::StdThread` in `boot`.

```rust
let app = aktor_block_on(aktor_main(setup)).er(())?;

let inserted = aktor_block_on(insert_user(&app, "Katten".into()));
aktor_block_on(app.close_with(inserted)).er(())?;
```

For Ctrl+C call `app.close_now()` in a `ctrlc` handler. Don't use `aktor_block_on` in async code!

## Roles

Give one connection a role so you can't accidentally call `main_count` on the archive.

```rust
pub struct MainDb;

#[aktor(role = MainDb)]
pub fn main_count(db: &Connection) -> rusqlite::Result<u32> {
    // ...
}

let main_db = AktorRole { role: MainDb, actor: database };
let main_db = app.start(main_db, ()).await.er(())?;

let count = main_count(&main_db).await.er(())?;
```

## Setup and cleanup errors

In `start`, `end`, threads, tasks and `close_with` you can use your normal `Result` (std errors, thiserror, anyhow), an `ErResult` or a pair `(E, String)` with your error and the report.

On failure `aktor_main` returns `(AktorStartError<E>, String)`. Use `.er(())?` with er. Without er you can log the report and pass the error on.

```rust
let app = aktor_main(setup).await.map_err(|(err, report)| {
    tracing::error!("{report}");
    err
})?;
```

- `Failed(error)` for an error from `boot`.
- `NeverRan` for an invalid setup or a thread that couldn't start.
- `Crashed` for an actor crash during startup, an ignored `app.start` error or a panic in a runner's `start`. A panic in `boot` resumes after cleanup.
- `Stopped` when the app started closing during startup.

If you need an extra value from `start` use `AktorStart::Opened` (`TryOpened` if it can fail). Return `AktorOpened { state, opened: ready }` and you'll get `(handle, ready)` from `app.start` like in the [SQLite worker](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md).

## on_close and on_failure

Only print the report in one place. With `KeepRunning`, `close_now().await` gives you the same `Result` that `on_close` gets, while `Exit` exits right after `on_close`. Your close fails if any of these happen:

- Your own error passed to `close_with`
- An actor panic or an error from the actor's `end` (just passing on a [stop you asked for](#closing-the-app) is quiet)
- A job, thread or task that fails with `OwnerCloses` or ends on its own with `OwnerFails` (in a runner this closes just the runner)
- A failed `MustFinish` during shutdown or a timeout

`on_failure` reports failures outside the close report.

- A failed [`aktor_spawn` or `aktor_spawn_local`](#background-work) job with `OwnerGoesOn`
- A failed thread or task with `AktorToApp`
- A failure in an [answer](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#result) you dropped unread
- A [runner](#runners) with `ToApp` or an unread `Return` report
- A panic in a thread or task's `end`
- A call after close
- An error passed to `close_with` after `on_close` starts

If you supply your own `end`, handle the error there. It won't go to `on_failure` unless `end` panics.

```rust
on_failure: Box::new(move |(failure, report)| {
    if failure.what == AktorWhat::Thread && failure.how == AktorHow::Crashed {
        popup(format!("The thread {} crashed", failure.name));
    }

    log(report);
}),
```

Don't wait for shutdown inside `on_failure`, shutdown waits for `on_failure`. If you have your own panic hook install it before starting the app or you lose the panic location in the report.

## Closing the app

A crash in a main actor and an explicit quit go through the same close path. Live runners stop first, then main actors finish their calls, jobs and `end` in reverse start order.

Drop doesn't close the app. `close_with` starts closing right away so you only have to await it in `main`.

```rust
let signal_app = app.clone();
tokio::spawn(async move {
    signal_app.close_with(tokio::signal::ctrl_c().await);
});

app.close_with(run(&app).await).await.er(())?;
```

If `run` fails with `AktorRunnerEnded` because you hit Ctrl+C (or a window thread with `OwnerCloses` returned `Ok(())`), passing that error to `close_with` still closes cleanly. Keep the original error when wrapping it with `.er(..)` or `Error::source()` so aktor can tell it came from the quit. Real failures (and failed `MustFinish` saves) still fail the close.

On a server handle SIGTERM and finish requests first (e.g. axum's `with_graceful_shutdown`) or they can hang waiting for the database.

`grace: AktorLimit::For(duration)` is for the whole shutdown. One stuck call can use it all up so the database misses `end`. The report lists what might be running or unsaved.

`AktorProcess::Exit` exits after `on_close` with code 0 on success or 1 on failure. A stuck thread can force a hard kill (137 in a Linux shell). Use `AktorProcess::KeepRunning` in tests or when you have work to do after the actors close.

If the database crashed a query can wait forever, so put a timeout on queries in another actor's `end`. For a socket read use `select!` with `aktor_stopping().stopped()`.

### Who's still running

On desktop and servers you can log each actor, job, thread or task that hasn't stopped in 2 seconds (including in runners).

```rust
aktor_on_slow_stop(&app, Duration::from_secs(2), |work| eprintln!("{work}"));
```

To show the list yourself call `app.running()`, `runner.running()` or `closing.running()` (from `let closing = app.close_now()`). Each `AktorRunning` has `at` for the current phase and `stopping` for the stop time.

Use `AktorLimit::Wait` and `AktorProcess::KeepRunning` to let the user decide when to quit.

## Other executors

You can start these in main or in a runner.

- `TokioThread` and `TokioTask` with `tokio`
- `StdThread` with `std_thread`
- `BrowserLocal` on the current page or worker with `browser_local`
- `BrowserThread` on [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md) with `browser_threads` (only `kind` needs a cfg)
- [Web Workers](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md) with `web_workers`

Save edits as you go in the browser, closing the tab can kill every worker without running `end`.

- `TokioLocal` keeps state on a Tokio `LocalSet` (keep driving it through close)
- `BevyLocal` runs on the local Bevy executor and `BevyTask` on a Bevy task pool (keep ticking the pools through startup and shutdown)

Use `AktorLocalMainSetup` with your own `clock` and `spawn` for [`Local`](https://github.com/Viterkim/aktor/blob/main/integrations/wasm/README.md), `Custom` and [Embassy](https://github.com/Viterkim/aktor/blob/main/integrations/embassy/README.md). `EmbassyLocal` runs on the board's local executor. If you need to call it from another core use `EmbassyCrossCore` (shared queue).

For a custom loop on a `LocalSet` enable `local` and `tokio` and poll `local::serve` alongside your own work.

```rust
async fn monitor(inbox: AktorInbox<'_, Meter>) {
    // Pin it once outside the loop so a tick can't cancel a running call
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
    kind: AktorKind::Custom { serve: monitor },
    start: AktorStart::Ready(async || Meter(0)),
    end: (),
};
let app = aktor_main(AktorLocalMainSetup {
    failure_ids: aktor_failure_ids(),
    on_failure: |(_, report)| eprintln!("{report}"),
    clock: local::clock::Tokio,
    spawn: |driver| {
        spawn_local(driver);
    },
    start: async |app| app.start(meter, ()).await,
    on_close: |closed| if let Err((_, report)) = closed { eprintln!("{report}") },
    grace: AktorLimit::For(Duration::from_secs(5)),
}).await.er(())?;
```
