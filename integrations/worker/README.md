# Browser SQLite (Web Workers)

You can run an actor like SQLite inside a browser Web Worker so it doesn't block the UI thread, using the same `#[aktor]` functions as native code.

Keep the contract next to the database state so the page and worker share it, and derive `AktorData` on the config, ready payload and errors that cross the worker boundary.

```rust
struct MainDb;

impl AktorWorkerContract for MainDb {
    type State = Database;
    type Role = MainDb;
    type Config = OpenConfig;
    type Ready = Opened;
    type StartError = OpenErr;
    type EndError = ();
}
```

With `wasm_browser_workers` on the page, start the worker with its contract and config:

```rust
use er::*;

let (db, opened) = aktor_start(AktorSetup {
    actors: AktorWorkerNew {
        name: "database".into(),
        kind: AktorKind::BrowserWebWorker::<MainDb>("/database-worker.js", AktorStuck::Kill),
        config,
        options: worker::Options {
            capacity: 32,
            max_outstanding_bytes: 4 * 1024 * 1024,
        },
    },
    on_close: |report| {
        if report.failed() {
            log(report);
        }
    },
    grace: Duration::from_secs(5),
}).await.er(())?;
```

With `wasm_browser_worker_server` enabled in the worker crate, you open SQLite in `start` and return the connection along with its ready payload (or just return the state directly when `type Ready = ();`):

```rust
worker::serve_setup::<MainDb>(|config| {
    AktorServe {
        start: AktorStart::Try(async move || -> ErResult<_, OpenErr> {
            let (db, opened) = opening(config).await?;

            Ok(AktorReady { state: db, ready: opened })
        }),
        end,
        hooks,
    }
})
.await.er(())?;
```

`serve_setup` runs until cleanup finishes. Capacity and byte limits come from the page's `options`, the worker never sets its own.

On the page, `opened` holds the ready payload (match `AktorStartError::Initializer { error }` for `OpenErr` on failure), and `db` takes ordinary actor calls:

```rust
#[derive(aktor::AktorData)]
struct Record {
    key: String,
    bytes: Vec<u8>,
}

#[derive(Er, aktor::AktorData)]
struct SaveErr {
    key: String,
}

#[aktor::aktor(role = MainDb)]
async fn save(db: &mut Database, record: Record) -> Result<(), (SaveErr, String)> {
    db.save(record).await
}

let (db, opened) = aktor_start(setup).await.er(())?;
save(&db, record).await.er(())?;
```

The worker sends back the typed `SaveErr` and its report. When the page calls `.er(())?`, er keeps both. Use `type Role = ();` for plain `#[aktor]` functions, or a role type when two workers share a state type.

Text in those errors has to be owned too, so er's usual `msg: &'static str` won't derive `AktorData`. Use `aktor::AktorMsg` there, it's a `Cow<'static, str>` that `.er("Save the record")` fills like before.

Passing the worker handle runs the call in the worker, and passing `&mut Database` runs it right on the page. If a body uses imports or macros like `params!` that only exist in the worker build, mark it `#[aktor(worker, role = MainDb)]` so the page only compiles the call (keep worker imports inside the body or behind the worker feature).

The page and worker compare a build ID before `start` runs so mismatched builds fail right away.

## Optional workers

Your database worker can live in main while optional workers like an archive indexer run as runners, so a runner can end while the database keeps answering:

```rust
let (archive, _) = aktor_run(&db, AktorRunnerSetup {
    actors: archive_setup,
    grace: Duration::from_secs(2),
    on_close: |report| log(report),
}).await.er(())?;

let rows = index(&archive, records).await.er_flat().er(())?;
```

The outer result says whether the archive ended, and the inner one belongs to `index`. Starting a new runner opens another worker.

## Shutdown

While the page is open, `db.close_now()` stops live runners first, then main actors in reverse order, and `db.wait_until_closed()` returns the final report. At each worker's `grace`, `AktorStuck::Kill` terminates it and `AktorStuck::Leave` waits.

Closing the tab can kill every worker without running `end`, so save edits when they're made.

## Build

You'll need the `wasm32-unknown-unknown` target and `wasm-bindgen-cli` matching the `wasm-bindgen` version in `integrations/Cargo.lock`, then from the repo root:

```sh
bash integrations/worker/build.sh
```

Then serve `integrations/worker/web`.

If several workers share a crate, give each worker build its own `--target-dir` and `RUSTFLAGS='--cfg aktor_serve="Counter"'` so it only links that state's call bodies (leave the flag off the page build).

[Example](src/browser.rs)
