# Examples / Patterns

The native examples use the `tokio` feature. When you're new, the [README](https://github.com/Viterkim/aktor#readme) has a whole program to copy.

Run the [full notes and player example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/tiny.rs) with `cargo run -p aktor --features tokio --example tiny`.

## Calling your functions

Write a function on the thing your actor owns, here a SQLite connection, and put `#[aktor]` on it.

```rust
#[aktor]
pub fn insert_user(db: &Connection, name: String) -> rusqlite::Result<i64> {
    db.execute("INSERT INTO user (name) VALUES (?)", [&name])?;

    Ok(db.last_insert_rowid())
}

let id = insert_user(&app, "Katten".into()).await?;
```

Pass the [handle](#starting-your-app) and it runs on the actor, pass a connection or transaction and it runs right there. An `Err` is yours, it doesn't close anything. Handles are cheap to clone.

A call borrows the handle, so in `tokio::spawn` it needs `.into_future()`.

```rust
tokio::spawn(insert_user(&app, "Katten".into()).into_future());
```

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

Dropping the reply leaves the call running. When you draw every frame anyway, use `let mut reply` and check `reply.try_take()` in the draw loop.

`.push()` queues even when the mailbox is full. With over 64 calls waiting (or your capacity if that's higher) and none done for a whole `grace`, the next push closes the app or just its runner. So split up a long import that others push behind.

## Timeout

```rust
let result = timeout(Duration::from_secs(3), kick(&lobby, peer)).await;
```

A call you drop before the actor got to it never runs. One that already started runs to its end and only the answer is lost, and after a timeout you don't know which of the two it was. Use `.push()` for what has to happen.

## Latest input

For search boxes or sliders where only the newest input matters, call `.latest()`. New inputs replace pending calls and drop unread results.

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

With an empty search box, start with `find_users::latest(&app)` to get the same pair. Store the sender in your window as `AktorLatestOf<find_users>`. On a `TokioTask` use `search.stored()` to get the same type.

Dropping the last sender ends the loop after the last result. Through a runner handle, the stream yields `Err(AktorRunnerEnded)` if the runner stops.

## Saving

For [one save on quit](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#save) a thread is enough. Here `settle` hands the newest state to the disk actor after every call, so nobody waits for it.

Start the disk actor first so it closes last. Put the sender from `save::latest(&disk)` in `lobby.disk`. The last edit still gets there when you send it right before quit. When the disk actor crashes or hangs first, the close report says so.

```rust
#[aktor]
fn ban(lobby: &mut Lobby, name: String) {
    lobby.saved.bans.insert(name);
}

fn settle(lobby: &mut Lobby) -> AktorNext {
    if lobby.saved != lobby.sent {
        lobby.sent = lobby.saved.clone();
        lobby.save += 1;
        lobby.disk.send(lobby.save, lobby.saved.clone());
    }

    AktorNext::AfterCall
}

let lobby = AktorNew { .. }.hooks(AktorHooks {
    turn: Some(settle),
    ..AktorHooks::NONE
});
```

`.latest()` can throw away the reply, even an `Err`. So [the disk actor](https://github.com/Viterkim/aktor/blob/main/aktor/examples/lobby.rs) sends the number it saved or the error back through a [slot](#slots). It retries a failed write in its `end`.

Return `AktorNext::At(time)` to run `settle` again then, like for a retry. With a time that's already over it keeps a core busy.

`settle` doesn't run after a call that crashed or got cut at the grace. To keep even those changes, send them from the lobby's `end`.

## Background work

Inside a call you can use `aktor_spawn(work, policy)` to run work alongside the actor (or `aktor_spawn_local` on a dedicated thread for `!Send` futures). Use `AktorAtStop::CanBeCut` for work like a refresh that can be dropped on stop, and `AktorAtStop::MustFinish` for a write that has to finish before `end` closes the files.

From outside, you can drop the receipt to leave the job running. After `end` it's too late to start a save and only the receipt says so.

```rust
let receipt = storage.spawn(write_body(file, bytes), AktorAtStop::MustFinish);
let written = receipt.await.er(())?;
```

A job that panics or returns an error closes its app or runner, even when nobody holds the receipt. Start any actors the job needs before this one so they stay open.

You can wake a blocking device loop on stop with a guard.

```rust
let _wake = aktor_stopping().on_stop(move || waker.wake());
device.wait();
```

The callback runs when the actor stops, or right away if it's already stopping.

## Runners

For something that starts and ends while your app stays up, like the connection to somebody's server.

```rust
let connection = aktor_runner(&app, AktorRunnerSetup {
    start: async |runner| runner.start(connection_actor, ()).await,
    // The app's `on_failure` hears it when this one fails. With `Tell(Box::new(|closed| ..))` only you do.
    on_close: AktorOnClose::ToApp,
    // `Own(duration)` when something in here takes longer to close than the rest of your app.
    grace: AktorGrace::LikeApp,
}).await.er(())?;

// `Err(AktorRunnerEnded)` ends the loop. In the `Ok` is what `read_message` returned.
while let Ok(message) = read_message(&connection).await {
    show(message.er(())?);
}
```

Dropping `connection` closes it. Reconnecting is just starting a new runner (if you're replacing a live one, await `connection.close_now()` first).

A failed runner doesn't close the app. Use `??` or er's `.er_flat()` when you don't care which of the two results failed.

Don't make everything a runner because it feels safer. That puts `Result<_, AktorRunnerEnded>` on every call again, for failures nobody can do anything about anyway.

### In a struct

```rust
struct Client {
    // For an actor on a thread.
    connection: AktorRunnerOf<Connection>,
    // For one on a `TokioTask`.
    lobby: AktorRunner<AktorInRunner<AktorOnTask<Lobby>>>,
}
```

### Several actors

Return a struct with their handles from `start`, and you get an `AktorRunner<Server>`. When one of them crashes the whole runner closes.

```rust
struct Server {
    database: AktorInRunner<Aktor<Connection>>,
    lobby: AktorInRunner<Aktor<Lobby>>,
}

async fn start_server(runner: &AktorRunnerStarting) -> ErResult<Server, ServerErr> {
    let database = runner.start(database_actor(), ()).await.er(())?;
    // `&database` is what the lobby needs, it gets the handle in its own `start`.
    let lobby = runner.start(lobby_actor(), &database).await.er(())?;

    Ok(Server { database, lobby })
}
```

`runner.start` only takes handles from the same runner. When an actor in there needs your app's database, move a clone into its `start` closure.

### A task next to an actor

In the same `start`, `runner.inside` gives you a handle without the `AktorRunnerEnded` around every call.

```rust
let inside = runner.inside(&database);
aktor_task(runner, http_setup, async move |stop| serve_http(inside, stop).await, |_| {});
```

Give HTTP `AktorLife::OwnerNeedsIt` so the runner hears when it fails, and `AktorAtStop::MustFinish` so it can still call the database for the last requests. Don't let that handle out of the runner, a call through it panics when the runner is closed.

For threads and tasks without an actor use [`aktor_empty_runner`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#several-that-stop-together).

## Slots

When you're drawing video, you want the newest frame. There's no point drawing the 10 you missed while you were busy.

```rust
let (mut slot, mut newest) = aktor_slot::<Frame>();
let old = slot.send(frame);
```

You can send without waiting and get the unread frame back in `old` so you can pick where to drop it. With the reader gone, `slot.is_finished()` is true and you get back the frame you just sent.

`newest.take()` gives you `Some(frame)` or `None` right away.

To wait for one, use `newest.next().await` or `newest.wait()` on a thread that may block. You get `AktorWait::Ready(frame)`, `WriterGone` after the last frame when the sender is gone, or `Stopped` when your thread or task is stopped.

For things that pile up between reads, like how far you scrolled, you can use `scroll.change(|total| *total.get_or_insert(0) += delta)`.

### Waiting on several slots

You can share a bell. It says `true` when it rang and `false` when your thread or task is stopped. Dropping a sender rings it too, so check `is_finished()` to know when you're done.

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

For your own queue, call `ring()` on a `bell.ringer()` after queuing something and when you drop the last sender.

With `wait_for(duration)` or `next_for(duration).await` the bell gives you `AktorRang::Yes`, `TimedOut` or `Stopped`. When you're pacing frames use `wait_until(next)` with an `AktorInstant`, so the time you spent drawing doesn't add up.

If a native sound callback sends to your slot or rings your bell, use `wait()` or `wait_for()` on the other end because waking an async task can run executor code in the callback.

## Test responses (presets)

In tests you can swap out SQLite with `Preset`.

```rust
use aktor::testing::{Preset, drive};

let users = Preset::new([insert_user::handler(async |_| Ok(7))]);
let app = aktor_main(AktorMainSetup {
    start: async |app| app.start(users, ()).await,
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|_| {}),
    grace: Duration::from_secs(5),
    process: AktorProcess::KeepRunning,
}).await.er_test()?;

let id = drive(&app, insert_user(&app, "Katten".into())).await?;
assert_eq!(id, 7);

app.close_now().await.er_test()?;
```

If a handler is missing or panics, `drive` fails the test with the close report instead of hanging.

Presets work right next to real actors. The handle is a `Mock<Connection>`, so a struct that holds your database needs a `type Database` with a `cfg(test)`, the app below does that.

[App with test presets](https://github.com/Viterkim/aktor/blob/main/aktor/examples/presets.rs)

[SQLite example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/sqlite/main.rs)

[Request example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/guide.rs)

## Starting your app

Start what stays up as long as your app in `boot`, like your database.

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
        kind: AktorKind::TokioThread { stuck: AktorStuck::Cancel },
        // `Ready(async || state)` when it can't fail, then `app.start` needs no `?`.
        start: AktorStart::Try(start_db),
        // `()` for nothing.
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
    // How long the app waits for somebody who hangs. Each `end` gets all of it.
    grace: Duration::from_secs(5),
    process: AktorProcess::Exit,
};
let app = aktor_main(setup).await.er(())?;

let inserted = insert_user(&app, "Katten".into()).await;
app.close_with(inserted).await.er(())?;
```

`app` is an `AktorMain<Aktor<Connection>>`, so you can call the database and [close the app](#closing-the-app) with the same handle. A `?` on the insert in `main` would skip the close on error.

An app without actors is `aktor_app`, for [threads and tasks](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md) and runners.

### Multiple actors

Start the one that others call first. They close in reverse start order.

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

    // It's your own function, so migrations go right here.
    migrate(&users).await.er("migrate")?;

    // What it needs, `&users` or `(&users, &files)`.
    let archive = app.start(archive_actor(), &users).await;

    Ok(App { users, archive })
}

// The `start` of the archive gets that handle, and can still call it in `end`.
async fn start_archive(users: Aktor<Connection>) -> Archive {
    // ...
}
```

Here you get an `AktorMain<App>`, so it's `insert_user(&app.users, name).await`.

### In a function

```rust
// Its start can't fail.
fn cache_actor() -> impl AktorDefinition<Aktor<Cache>> { .. }

// Its start can fail.
fn users_actor() -> impl AktorTryDefinition<Aktor<Connection>, rusqlite::Error> { .. }

// It needs the users.
fn archive_actor() -> impl AktorDefinition<Aktor<Archive>, Aktor<Connection>> { .. }
```

### Queue size and hooks

```rust
let users = AktorNew { .. }
    // How many calls can wait, 64 without it.
    .capacity(128)
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(Duration::from_secs(3600), optimize)],
        after_each: Some(Box::new(|_, operation| println!("{} is done", operation.name))),
        ..AktorHooks::NONE
    });
```

Here `optimize` is an `async fn` that takes `&mut Connection`. For the `turn` hook see [Saving](#saving).

### Without async

Use `aktor_block_on` to wait in plain code. With `AktorKind::StdThread { stuck: AktorStuck::Cancel }` in `boot` you need only the `std_thread` feature and you never see tokio.

```rust
let app = aktor_block_on(aktor_main(setup)).er(())?;

let inserted = aktor_block_on(insert_user(&app, "Katten".into()));
aktor_block_on(app.close_with(inserted)).er(())?;
```

For Ctrl+C the `ctrlc` crate works, call `app.close_now()` in its handler. Don't use `aktor_block_on` in async code, it blocks the thread.

## Roles

If two actors share a state type (like two SQLite `Connection`s), you can tag one with a role so Rust stops you from mixing up their queries.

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

You can use your normal `Result` in an actor's `start` and `end`, in a thread or a task and with `close_with`. Any std error works (including thiserror), and so does anyhow. You can also use `ErResult` or `(E, String)`, your typed error and its report.

On startup failure `aktor_main` gives you `(AktorStartError<E>, String)`. Log the report before you pass the error on, on its own that only says `AktorStartError::Failed`.

```rust
let app = aktor_main(setup).await.map_err(|(err, report)| {
    tracing::error!("{report}");
    err
})?;
```

`AktorStartError::Failed(error)` has what your `boot` returned. You get `Crashed` when an actor panicked while starting, `Stopped` when somebody quit by then, and `NeverRan` when it never got its thread or its setup is wrong.

Inside `boot` a failed `app.start` gives you the actor's own error, here `(rusqlite::Error, String)`. The app is closing by then, so a fallback like an in memory database goes in the actor's own `start`.

With `AktorStart::Opened` return `AktorOpened { state, opened: ready }` from `start` and `app.start` gives you `(handle, ready)`. With `TryOpened` both come in a `Result`. For a browser worker see the [SQLite worker](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md).

## Who hears it when something breaks

`on_close` hears why the app closed and gets an `Err` when something went wrong.

- You closed it with `close_with(Err(..))`. When somebody quit first, `on_failure` gets that error instead
- An actor crashed, its `end` failed or one of its jobs failed. An `Err` from a query is yours
- A thread or a task with `EndsOwner` or `OwnerNeedsIt` failed. In a runner that only closes the runner
- A `MustFinish` failed while the app was closing, or something still hung when the `grace` was over

`on_failure` hears what broke while the app goes on.

- A thread or a task with `|went| went` or `|went| went.into_result()`, when nobody asks for its `result()` within a second of the failure
- A runner with `AktorOnClose::ToApp`, unless you await its `closed()` or `close_now()`
- An `end` of a thread or a task that panicked
- A call to a closed actor

Any other `end` and `AktorOnClose::Tell(..)` are yours. The failures that close the app still go to `on_close`.

`on_failure` gets the report, and an `AktorFailure` for when you want to say it in your own words.

```rust
on_failure: Box::new(move |(failure, report)| {
    if failure.what == AktorWhat::Thread && failure.how == AktorHow::Crashed {
        popup(format!("The thread {} crashed", failure.name));
    }

    log(report);
}),
```

Don't wait for the close in there, the close waits for it. Set your own panic hook before the app starts or the report can't say where it panicked.

## Closing the app

Dropping `app` doesn't close anything. Calling `close_with` starts the close right away, so the Ctrl+C handler can just call it and return. In `main` always await it or the process can exit halfway through a save.

```rust
// Right after `aktor_main`
let signal_app = app.clone();
tokio::spawn(async move {
    signal_app.close_with(tokio::signal::ctrl_c().await);
});

// At the end of `main`
app.close_with(run(&app).await).await.er(())?;
```

On a server you want the same for SIGTERM. Let your web server finish first, like with axum's `with_graceful_shutdown`, or a request can sit there waiting for a database that's gone.

On quit or a crash, live runners, threads and tasks stop first, then main actors run `end` in reverse start order. So an export can still ask the database for its last rows. Calls that already wait in the queue still run before the `end` of their actor.

Use `?` on calls to a runner and on jobs. After a normal Ctrl+C a job that ends with `AktorRunnerEnded` is no failure and the app exits with 0.

`grace` is how long the app waits for somebody who hangs, so take what the slowest save needs. After that `Cancel` drops the call and runs `end`. `Leave` is for a writer that calls a database in its `end`, that one gets as long as the close can wait. You can't drop code that blocks, so that keeps running and the report says so.

With `AktorProcess::Exit` the process ends after `on_close`, exit code 0 for a clean close and 1 if something failed. When a thread still hangs by then it may have to kill itself, that is 137 in a Linux shell.

Use `AktorProcess::KeepRunning` to get past the `.await` on `close_with` or `close_now`, like in tests. A call to a crashed main actor still waits forever.

If the database crashed, a call to it from another actor's `end` never returns, so put a timeout around that one.

A read that can sit on a socket forever should give up on `aktor_stopping().stopped()`, or it gets cut at the grace and that's a failure.

## Other executors

`TokioThread` and `TokioTask` come with the `tokio` feature, `StdThread` with `std_thread`, `BrowserThread` with `browser_threads`, `BrowserLocal` with `browser_local` and [Web Workers](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md) with `web_workers`. All of these can be a runner. Closing a browser tab can kill every worker without running `end`, so save edits when they're made.

- `TokioLocal` keeps state on a Tokio `LocalSet` (keep driving it through close)
- [`Local`](https://github.com/Viterkim/aktor/blob/main/integrations/wasm/README.md) runs on the clock and spawner you supply
- `BrowserLocal` stays on the page or worker where you started it
- `BrowserThread` is a thread like on desktop, on [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md). The `kind` is the only line that needs a cfg
- [`EmbassyLocal`](https://github.com/Viterkim/aktor/blob/main/integrations/embassy/README.md) runs on the board's local executor
- With `EmbassyCrossCore` you can call the actor from another core over a shared queue
- `BevyLocal` runs on the local Bevy executor and `BevyTask` on a Bevy task pool. Keep ticking the pools yourself while the app starts and closes
- With `Custom` you can use your own loop, start with `local::serve`

For `Local`, `Custom`, `EmbassyLocal` and `EmbassyCrossCore` use `AktorLocalMainSetup`, that one also wants a `clock` and a `spawn`. Here's a loop of your own on a `LocalSet`, with the `local` and `tokio` features.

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
    kind: AktorKind::Custom { stuck: AktorStuck::Cancel, serve: monitor },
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
    grace: Duration::from_secs(5),
}).await.er(())?;
```
