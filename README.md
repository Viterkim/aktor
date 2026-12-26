# Aktor, not an actor framework

Lifetime helper for sharing code between platforms, actor style (tokio, std threads, the browser and embassy).

You write normal functions. Aktor does the channels behind them, closes everything properly when your app quits or crashes, and lets you run the same functions on all those platforms.

- An actor owns something the rest of your app calls, like your database
- A thread is your own code with a thread for itself, like a decoder or a render loop. Nobody calls it
- A task is async code that shares its threads with others, like a chat or a download
- A runner is a few of those that go down together while the app stays up, like everything around one server

This page is about actors. When nobody calls your code, start at [Threads and tasks](aktor/docs/threads-and-tasks.md).

```toml
[dependencies]
aktor = { version = "0.0.20", features = ["tokio"] }
```

## Normal functions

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

The connection lives on its own thread, and you call your functions from anywhere in your app.

```rust
add_note(&app, "ring til BingoManden".into()).await.er(())?;

let notes = count_notes(&app).await.er(())?;
```

You don't write a message enum or a oneshot for every answer or a loop with a giant match. You organize your functions however you want without java style giant impls. Go to definition goes to the SQL or whatever you wrote instead of digging through 4 layers of Request/Response enums.

Inside you can even call your other functions with the `db` you already have, so you don't need to manually make sub helper functions.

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

Your functions don't know where they run, you pick that once when you start the actor. On your server the database can have its own thread, in the browser it's [SQLite in a Web Worker](integrations/worker/README.md). A sensor on a board without `std` runs on [embassy](integrations/embassy/README.md). The call looks the same in all of them.

## Things that come and go

When something in main dies (what you started at boot, like the database), the app closes, no restart. That's why there's no "database gone" wrapper around every query, there's nothing useful left to do without your database anyway. A call that still waits for it just never comes back.

If something starts later and can finish or go down while the app keeps running (like a video you ask for its frames or a connection to someone else's server), you can start it as a runner with `aktor_runner`. Calls to a runner tell you when it's over.

```rust
async fn draw(video: &AktorRunnerOf<Video>) {
    let Ok(frame) = next_frame(video).await else {
        return; // the video ended
    };

    show(frame);
}
```

## When it closes

On quit or a crash your actors run their `end`, the last one you started goes first, so your data gets saved. Then you get one report. Say somebody adds a `search` that panics, you see which function it was, who called it and the line that panicked.

```text
Shutdown failed
AktorFailureSource::Actor { name: "db", kind: TokioThread, phase: AktorPhase::Call { name: "notes::search" } } @ src/main.rs:74:28
`- panicked at src/notes.rs:52:9: query is missing a WHERE
```

Ctrl+C is yours to hook up, that's [a few lines](aktor/docs/examples.md#closing-the-app).

## All together

With `add_note`, `count_notes` and `import` from above:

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
        kind: AktorKind::TokioThread { stuck: AktorStuck::Cancel },
        start: AktorStart::Try(open_db),
        end: close_db,
    };
    app.start(db, ()).await.er(())
}

#[tokio::main]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
        start: boot,
        grace: Duration::from_secs(2),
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

Every field is required so you don't accidentally skip `end`. `on_close` hears why the app closed, also when `run` fails, and the exit code is 1 then. `on_failure` hears what breaks while the app goes on, like a thread or a runner.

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
