# Aktor, not an actor framework

Write normal functions, call them with a handle and `.await`. Go to definition takes you straight to the SQL or whatever you wrote. Each actor runs one call at a time on its own thread, task or browser worker.

```toml
[dependencies]
aktor = { version = "0.0.14", features = ["tokio"] }
```

[Full examples / usage patterns](aktor/docs/examples.md)

## Normal functions on a SQLite connection

Write a function that takes `&Connection` and put `#[aktor]` on it. You can call it through an actor handle, or pass a `&Connection` or `&Transaction` directly to run it right there.

```rust
use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[derive(Er)]
struct DbErr;

#[aktor]
async fn add_note(db: &Connection, body: String) -> ErResult<(), DbErr> {
    db.execute("INSERT INTO notes(body) VALUES (?1)", [body]).er(())?;
    Ok(())
}
```

Main is for things that stay up with your app, like your database. You start them once at boot, and every field on `AktorNew` is required so you don't accidentally skip `end` or queue size.

```rust
async fn start_db() -> ErResult<Connection, DbErr> {
    let db = Connection::open("tiny.db").er(())?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS notes(body TEXT)").er(())?;

    Ok(db)
}

fn end_db(db: Connection) -> ErResult<(), DbErr> {
    if let Err((_db, error)) = db.close() {
        er_bail!(DbErr, error);
    }

    Ok(())
}

let (app, _) = aktor_start(AktorSetup {
    actors: AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Try(start_db),
        end: end_db,
        hooks: AktorHooks::NONE,
        capacity: 32,
    },
    grace: AktorGrace {
        duration: Duration::from_secs(2),
        stuck: AktorGroupStuck::AbortProcess,
    },
    on_close: |report| eprintln!("{report}"),
}).await.er(())?;

if let Err(error) = add_note(&app, "frame 1".into()).await {
    eprintln!("{}", error.er_report());
}
```

A call on main returns whatever your function declares, with no "database gone" wrapper around every query. Inside a query, pass the `&Connection` you already have instead of your own handle (calling your own handle queues behind yourself and deadlocks).

## Closing the app

A crash in main or calling `app.close_now()` from Quit or Ctrl+C both take the same close path. Live runners stop first on their own grace, then main actors run `end` in reverse start order. Dropping an `app` clone leaves the app running because drop can't await your saves in `end`, so `main` stays on `app.wait_until_closed()`.

```rust
let quit = app.clone();
tokio::spawn(async move {
    if let Err(error) = tokio::signal::ctrl_c().await {
        eprintln!("Ctrl+C handler failed: {error}");
    }
    quit.close_now();
});

let closed = app.wait_until_closed();
tokio::spawn(async move {
    if let Err(error) = play(&app).await {
        eprintln!("{}", error.er_report());
    }
});

let report = closed.await;
```

`play` runs in its own task so `main` can stay on `wait_until_closed()`, and `on_close` always gets the final report either way.

## Runners (things that come and go)

If something starts later and can finish or go down while the app keeps running (like a video player or a connection to someone else's server), you can start it as a runner with `aktor_run`.

```rust
#[derive(Er)]
struct PlayErr;
async fn play(app: &AktorStarted<Aktor<Connection>>) -> ErResult<(), PlayErr> {
    let (player, _) = aktor_run(app, AktorRunnerSetup {
        actors: AktorNew {
            name: "player".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Ready(async || Player(0)),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 8,
        },
        grace: Duration::from_secs(1),
        on_close: |report| {
            if report.failed() {
                eprintln!("{report}");
            }
        },
    }).await.er(())?;

    let frame = next_frame(&player).await.er(())?;
    add_note(app, format!("frame {frame}")).await.er(())?;

    Ok(())
}
```

Since a runner can end while the app stays up, calls through it wrap your function's result in `Result<_, AktorRunnerEnded>` (`call.await.er_flat().er(e)?` with er, or `call.await??` with thiserror or anyhow). Dropping a runner closes it, and its own `on_close` gets its report. Reconnecting is just starting a new runner.

If you want to try the full notes and player example, run `cargo run -p aktor --features tokio --example tiny`. It writes one note to `tiny.db` and waits for Ctrl+C. [Complete example](aktor/examples/tiny.rs)

## Where work belongs

- Same tuple: actors that live and die together, like a recorder and its meter in one runner. Put the database before anything that writes to it so the writer can still flush in `end`.
- Background job (`aktor_spawn`): work tied to one actor, using `AktorJob::DropAtStop` for loops or `AktorJob::FinishBeforeEnd` for writes that need to finish before `end`.
- Runner (`aktor_run`): anything with its own lifetime, grace and report.

In the browser, closing the tab can kill every worker without running `end`, so save edits when they're made.

## Docs

[Examples / Patterns](aktor/docs/examples.md)

[Good and bad](aktor/docs/good-and-bad.md)

[Changelog](changelog.md)

[The same SQLite query with tokio-rusqlite and Aktor](aktor/docs/compare-libs.md)

[Performance](aktor/docs/performance.md)

[Browser SQLite](integrations/worker/README.md)

[Shared memory browser threads](integrations/threads/README.md)

[Remote services](aktor-remote/README.md)

[Embassy](integrations/embassy/README.md)

## Links

[Docs.rs](https://docs.rs/aktor/latest/aktor/)

[Crates.io for the lib](https://crates.io/crates/aktor)

[Crates.io for the macros](https://crates.io/crates/aktor-macros/)

[Crates.io for aktor-remote](https://crates.io/crates/aktor-remote)

[Libs.rs](https://lib.rs/crates/aktor)

[GitHub Repo](https://github.com/Viterkim/aktor)
