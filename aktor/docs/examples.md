# Examples / Patterns

The native examples use `use aktor::*;` with the `tokio` feature.

## Basic actor

Every field on `AktorNew` is required so `end` and `capacity` are always an explicit choice:

```rust
use aktor::*;
use rusqlite::Connection;
use std::time::Duration;

#[aktor]
pub async fn insert_user(db: &Connection, name: String) -> rusqlite::Result<i64> {
    db.execute("INSERT INTO user (name) VALUES (?)", [&name])?;

    Ok(db.last_insert_rowid())
}

let (users, _) = aktor_start(AktorSetup {
    actors: AktorNew {
        name: "users".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Try(start_db),
        end: end_db,
        hooks: AktorHooks::NONE,
        capacity: 128,
    },
    on_close: |report| {
        if report.failed() {
            eprintln!("{report}");
        }
    },
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        stuck: AktorGroupStuck::KeepRunning,
    },
}).await?;

let id = insert_user(&users, "Katten".into()).await?;
```

The first await opens the connection, then calls return the SQLite result directly. Use `start: AktorStart::Ready(async || state)` when startup can't fail.

## Multiple actors

Actors that live and die together go in a tuple:

```rust
let (started, _) = aktor_start(AktorSetup {
    actors: (users_actor, archive_actor),
    on_close: |report| eprintln!("{report}"),
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        stuck: AktorGroupStuck::KeepRunning,
    },
}).await?;

let (users, archive) = (&started.0, &started.1);
let id = insert_user(users, "Katten".into()).await?;
```

You can clone any handle to move it into another task, and `started.close_now()` stops the whole tuple.

If `archive_actor` needs `users` during startup, just take the `users` handle as a parameter in `start_archive`. Aktor passes the matching earlier handle once it's ready, and closes in reverse order so the archive can still query `users` in `end` (use roles if two earlier handles share a type).

## Closing the app

A panic in main and an explicit quit go through the same close path: live runners stop first, then main actors finish calls, jobs and `end` in reverse start order. Any clone can request close, and any task can wait for the report.

```rust
app.close_now();
let report = app.wait_until_closed().await;
report.into_result().er(())?;
```

`Kill` cuts stuck work at the actor's grace, while `Leave` waits up to the group's hard deadline (`AbortProcess` exits, `KeepRunning` returns a report naming whatever was left). Put fallible saves in `end` so `on_close` sees if cleanup failed.

## A connection that comes and goes

A server connection can go down while your database stays up, so it fits best as a runner:

```rust
let (connection, _) = aktor_run(&app, AktorRunnerSetup {
    actors: connection_setup,
    grace: Duration::from_secs(2),
    on_close: |report| eprintln!("{report}"),
}).await.er(())?;

let message = read_message(&connection).await.er_flat().er(())?;
```

The outer result says whether the runner ended, and the inner one belongs to `read_message`. Reconnecting is just starting a new runner (if you're replacing a live one, close and await it first).

## Finite work

A capture loop can return its recording straight to the caller once it reaches EOF:

```rust
let (capture, _) = aktor_run(&app, AktorRunnerSetup {
    actors: AktorNew {
        name: "capture".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorWork::run(
            async move |_: Aktor<()>| device.record_until_eof().await,
            AktorJob::DropAtStop,
        ),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 1,
    },
    grace: Duration::from_secs(5),
    on_close: |report| log(report),
}).await.er(())?;

let frames = capture.result().await.er_flat().er(())?;
```

Returning ends the work and closes the runner, and `capture.result()` waits for what it returned (with `AktorRunnerEnded` on the outside if the runner stopped early, and the full error report sent to `on_close`). Use `FinishBeforeEnd` instead of `DropAtStop` if you want it to finish saving on stop, or `capture.into_owner()` if you don't need the result.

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

## Send, cast and timeout

```rust
// Queue now, read reply later (dropping reply leaves it running)
let reply = insert_user(&database, "Katten".into()).send().await;
let id = reply.await?;

// Send without waiting for a reply (functions returning ())
clear(&counter).cast().await;

// Timeout on a reply (if it times out, the call keeps running and you can await reply again)
let mut reply = insert_user(&database, "Katten".into()).send().await;
let id = reply.timeout(Duration::from_secs(2)).await??;
```

## Latest input

For search boxes or sliders where only the newest input matters, mark the function `#[aktor(latest)]` and call `.latest()`. New inputs replace pending calls and drop unread results:

```rust
#[aktor(latest)]
async fn find_users(db: &mut Connection, text: String) -> rusqlite::Result<Vec<User>> {
    // ...
}

let (search, mut results) = find_users(&database, "kat".into()).latest();
on_text_changed(move |text| search.send(text));

while let Some(rows) = results.next().await {
    show_rows(rows?);
}
```

Store the sender in a UI struct as `find_users::Sender`, or open a session before you have the first input with `find_users::latest(&database)`. Dropping the sender ends the loop after the last result. Through a runner handle, the stream yields `Err(AktorRunnerEnded)` if the runner stops.

## Roles

If two actors share a state type (like two SQLite `Connection`s), you can tag one with a role so Rust stops you from mixing up their queries:

```rust
pub struct MainDb;

#[aktor(role = MainDb)]
pub async fn main_count(db: &Connection) -> rusqlite::Result<u32> {
    // ...
}

let (main_db, _) = aktor_start(AktorSetup {
    actors: AktorRole { role: MainDb, actor: database_setup },
    on_close: |_| {},
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        stuck: AktorGroupStuck::KeepRunning,
    },
}).await?;

let count = main_count(&main_db).await?;
```

## Background work

Inside a call, `aktor_spawn(work, policy)` runs work alongside the actor (or `aktor_spawn_local` on a dedicated thread for `!Send` futures). Use `AktorJob::DropAtStop` for work like a refresh that can be dropped on stop, and `AktorJob::FinishBeforeEnd` for a write that has to finish before `end` closes the files. Work spawned while closing is dropped.

From outside, `handle.spawn(work, policy)` gives you an `AktorOwnerTask` receipt. You can drop it to leave the job running, or await it for the result:

```rust
let receipt = storage.spawn(write_body(file, bytes), AktorJob::FinishBeforeEnd);
let written = receipt.await?;
```

If close drops a job, its receipt returns `AktorJobError::Dropped`. If a job needs to call another actor while draining, put that actor earlier in the tuple so it stays open.

If you have a blocking device loop, you can wake it on stop with a guard:

```rust
let _wake = aktor_stopping().on_stop(move || waker.wake());
device.wait();
```

The callback runs when the actor stops, or right away if it's already stopping.

## Setup and cleanup errors

`start`, `end` and `AktorWork::run` take errors as `(E, String)`: your typed error and its report. `ErResult` converts automatically.

```rust
async fn open_database() -> ErResult<Connection, OpenErr> {
    connect().await.er(())
}

let database = AktorNew {
    name: "db".into(),
    kind: AktorKind::TokioThread(AktorStuck::Kill),
    start: AktorStart::Try(open_database),
    end: close_database,
    hooks: AktorHooks::NONE,
    capacity: 32,
};
```

With `thiserror`, implement `From` into the pair once and pass your normal `Result`:

```rust
#[derive(Debug, thiserror::Error)]
enum DbError {
    #[error("could not open the database: {0}")]
    Open(#[from] rusqlite::Error),
}

impl From<DbError> for (DbError, String) {
    fn from(error: DbError) -> Self {
        let report = error.to_string();
        (error, report)
    }
}

async fn open_database() -> Result<Connection, DbError> {
    Ok(Connection::open("app.db")?)
}

start: AktorStart::Try(open_database),
```

With `anyhow`, you can't write that `From` impl, so map once with `.map_err(|e| { let report = format!("{e:?}"); (e, report) })`.

Failed startup returns `(AktorStartError<E>, String)` (match `Initializer { error }` for your own error). On native threads and Tokio tasks, `AktorStart::Opened` and `TryOpened` let startup hand an extra value back to the caller as `(state, opened)`.

## Test responses (presets)

In tests you can swap out SQLite with `Preset`:

```rust
use aktor::testing::{Preset, drive};

let (started, _) = aktor_start(AktorSetup {
    actors: Preset::<Connection>::new([insert_user::handler(async |_| Ok(7))]),
    on_close: |_| {},
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        stuck: AktorGroupStuck::KeepRunning,
    },
}).await?;

let id = drive(&started, insert_user(&started, "Katten".into())).await?;
assert_eq!(id, 7);

started.close_now();
started.wait_until_closed().await.into_result()?;
```

If a handler is missing or panics, `drive` fails the test with the close report instead of hanging.

Presets work right next to real actors in a tuple, and adding a handler again overrides the old one.

[App with test presets](https://github.com/Viterkim/aktor/blob/main/aktor/examples/presets.rs)

[SQLite example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/sqlite/main.rs)

[Request example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/guide.rs)

## Other executors

`TokioThread`, `StdThread`, `TokioTask` and `BrowserWebWorker` are the main targets: calls on main return what the function declares, and all four support runners. Closing a browser tab can kill every worker without running `end`, so save edits while the page is open.

- `TokioLocal` keeps state on a Tokio `LocalSet` (keep driving it through close)
- `Local` runs on the spawner and clock you supply
- `BrowserLocal` uses the page's event loop and browser clock
- `BrowserThread` shares Wasm memory across threads (inputs must be `Send`)
- `EmbassyLocal` runs on the board's local executor
- `EmbassyCrossCore` lets another core call the actor over a shared queue
- `BevyLocal` keeps state on the local Bevy executor
- `BevyTask` runs on a Bevy task pool and returns the function's output directly
- `Custom` gives your runner the inbox to poll

The local and cross core handles above (everything except `BevyTask`) still wrap the function's output in a delivery result.
