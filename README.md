# Aktor, not an actor framework

Lifetime helper for sharing code between platforms, actor style (tokio, std threads, the browser and embassy).

You can write normal functions and organize them however you want, without java style giant impls. 

Go to definition works and goes to the SQL or whatever you wrote instead of digging through 4 layers of Request/Response enums where you only ever get one variant back anyway.

```toml
[dependencies]
aktor = { version = "0.0.18", features = ["tokio"] }
```

## Normal functions on a SQLite connection

First arg like `&Connection` decides if its the listener/handle, and `#[aktor]` is all you need for that function in most cases. You can call it through an actor handle to queue it on the database thread, or pass a `&Connection` or `&Transaction` directly.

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

Main is for things that stay up with your app, like your database. You start them once at boot, and every field on `AktorNew` is required so you don't accidentally skip `end`. On quit or a crash, `end` runs in reverse start order and you get one report in `on_close`.

```rust
let (app, _) = aktor_start(AktorSetup {
    actors: AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        start: AktorStart::Try(start_db),
        end: end_db,
    },
    grace: AktorGrace {
        duration: Duration::from_secs(2),
        process: AktorProcess::End,
    },
    on_close: |report| eprintln!("{report}"),
}).await.er(())?;

let result = add_note(&app, "frame 1".into()).await;

app.close_with(result).await;
```

When something in main dies, the app closes, no restart. That's why there's no "database gone" wrapper around every query, there's nothing useful left to do without your database anyway.

If something starts later and can finish or go down while the app keeps running (like a video player or a connection to someone else's server), you can start it as a runner with `aktor_run`.

## Docs

[Examples / Patterns](aktor/docs/examples.md)

[Good and bad](aktor/docs/good-and-bad.md)

[Changelog](changelog.md)

[The same SQLite query with tokio-rusqlite and Aktor](aktor/docs/compare-libs.md)

[Performance](aktor/docs/performance.md)

[Browser SQLite](integrations/worker/README.md)

[Shared memory browser threads](integrations/threads/README.md)

[AktorData without actors](aktor-data/README.md)

[Remote services](aktor-remote/README.md)

[Embassy](integrations/embassy/README.md)

## Links

[Docs.rs](https://docs.rs/aktor/latest/aktor/)

[Crates.io for the lib](https://crates.io/crates/aktor)

[Crates.io for the macros](https://crates.io/crates/aktor-macros/)

[Crates.io for aktor-data](https://crates.io/crates/aktor-data)

[Crates.io for aktor-remote](https://crates.io/crates/aktor-remote)

[Libs.rs](https://lib.rs/crates/aktor)

[GitHub Repo](https://github.com/Viterkim/aktor)
