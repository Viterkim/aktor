# Aktor, not an actor framework

Lifetime helper for sharing code between platforms, actor style (tokio, std threads, the browser and embassy).

If the program can't do anything useful without it, it's main, like your database or the worker holding your storage. When something in main dies, the app closes, no restart. That's why a query just returns what you wrote without a "database gone" error on every call.

If something starts later and can finish or go down while the app keeps running (like a video player or a connection to someone else's server), you can start it as a runner with `aktor_runner`. Then you get `Err(AktorRunnerEnded)` if it closes before answering.

To run a decoder without an actor see [threads and tasks](aktor/docs/threads-and-tasks.md).

```toml
[dependencies]
aktor = { version = "0.0.20", features = ["tokio"] }
```

## Normal functions

Write normal functions and organize them however you want, without java style giant impls. Go to definition takes you to the SQL or whatever you wrote, not 4 layers of Request/Response enums where each call only ever gets one variant back anyway.

```rust
#[derive(Er)]
struct AddNoteErr;
#[aktor]
fn add_note(db: &Connection, body: String) -> ErResult<(), AddNoteErr> {
    db.execute("INSERT INTO notes(body) VALUES (?1)", [body]).er(())?;

    Ok(())
}

#[derive(Er)]
struct CountNotesErr;
#[aktor]
fn count_notes(db: &Connection) -> ErResult<i64, CountNotesErr> {
    db.query_row("SELECT count(*) FROM notes", [], |row| row.get(0)).er(())
}
```

Pass the handle and `.await` (also for a plain `fn`).

```rust
add_note(&app, "ring til BingoManden".into()).await.er(())?;

let notes = count_notes(&app).await.er(())?;
```

Inside a query just pass the connection or transaction you already have. Don't call your own handle, you'd deadlock (the actor runs one call at a time).

```rust
#[derive(Er)]
struct ImportErr;
#[aktor]
async fn import(db: &mut Connection, notes: Vec<String>) -> ErResult<(), ImportErr> {
    let tx = db.transaction().er(())?;

    for note in notes {
        add_note(&tx, note).await.er(())?;
    }

    tx.commit().er(())
}
```

For error handling i use [er](https://github.com/Viterkim/er) but you can use whatever you want.

## The same code everywhere

Use `#[aktor(worker)]` to share the query between desktop and [SQLite in a Web Worker](integrations/worker/README.md). Return the error and report as a pair so the worker can send both back.

On a board without `std` you can call a sensor the same way with [embassy](integrations/embassy/README.md).

## Things that come and go

If `next_frame` returns a `Frame` you get `Result<Frame, AktorRunnerEnded>` through the runner.

```rust
async fn draw(video: &AktorRunnerOf<Video>) {
    let Ok(frame) = next_frame(video).await else {
        return;
    };

    show(frame);
}
```

Drop the runner to stop the video, or use `video.close_now().await` if you need to wait for cleanup.

## When it closes

`add_note` returns its own errors. A panic closes the app and the call never returns.

```text
Shutdown failed
AktorFailureSource::Actor { name: "db", kind: TokioThread, phase: AktorPhase::Call { name: "notes::search" } } @ src/main.rs:74:28
`- panicked at src/notes.rs:52:9: query is missing a WHERE
```

A crash and your own quit take the same path. Live runners stop first, then main actors run `end` in reverse start order, and `on_close` gets one report.

Start the database first so other actors can still save to it in `end`. You hook up [Ctrl+C](aktor/docs/examples.md#closing-the-app) yourself.

## All together

Use `add_note`, `count_notes` and `import` from above.

```sh
cargo add aktor er rusqlite tokio --features aktor/tokio,rusqlite/bundled,tokio/full
```

```rust
use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

async fn open_db() -> rusqlite::Result<Connection> {
    let db = Connection::open("notes.db")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS notes(body TEXT)")?;

    Ok(db)
}

fn close_db(db: Connection) -> rusqlite::Result<()> {
    db.execute_batch("PRAGMA optimize")
}

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorMainStarting) -> ErResult<Aktor<Connection>, BootErr> {
    let db = AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(open_db),
        end: close_db,
    };
    app.start(db, ()).await.er(())
}

#[tokio::main]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
        start: boot,
        grace: AktorLimit::For(Duration::from_secs(2)),
        process: AktorProcess::Exit,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
    }).await.er(())?;

    app.close_with(run(&app).await).await.er(())?;
    Ok(())
}

#[derive(Er)]
struct AppErr;
async fn run(db: &Aktor<Connection>) -> ErResult<(), AppErr> {
    import(db, vec!["køb kattemad".into(), "kæl med katten".into()]).await.er(())?;
    println!("{} notes", count_notes(db).await.er(())?);

    Ok(())
}
```

Use `end: ()` if there's nothing to clean up. `on_failure` reports errors that leave the app running, like a runner crash with `AktorOnClose::ToApp`.

A `?` on `run(&app).await` would skip the close on error. Use `close_with` so the database can run `end`. `AktorProcess::Exit` exits after `on_close` (0 on success, 1 on failure). In tests use `AktorProcess::KeepRunning` for the report.

## Docs

[Threads and tasks](aktor/docs/threads-and-tasks.md)

[Examples / Patterns](aktor/docs/examples.md)

[Good and bad](aktor/docs/good-and-bad.md)

[In the browser, drawing and sound](aktor/docs/browser.md)

[Changelog](changelog.md)

[The same SQLite query with tokio-rusqlite and Aktor](aktor/docs/compare-libs.md)

[Performance](aktor/docs/performance.md)

[Browser SQLite](integrations/worker/README.md)

[Shared memory browser threads](integrations/threads/README.md)

[pakke, the binary format for workers and remote calls](https://github.com/Viterkim/pakke)

[Remote services](aktor-remote/README.md)

[Embassy](integrations/embassy/README.md)

## Links

[Docs.rs](https://docs.rs/aktor/latest/aktor/)

[Crates.io for the lib](https://crates.io/crates/aktor)

[Crates.io for the macros](https://crates.io/crates/aktor-macros/)

[Crates.io for aktor-remote](https://crates.io/crates/aktor-remote)

[Libs.rs](https://lib.rs/crates/aktor)

[GitHub Repo](https://github.com/Viterkim/aktor)
