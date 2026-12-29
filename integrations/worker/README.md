# Browser SQLite (Web Workers)

Put `#[aktor(worker)]` on your state and queries to run the same SQLite code on desktop and in a Web Worker.

```rust
use aktor::*;
use er::*;

#[aktor(worker)]
pub struct Store {
    pub db: rusqlite::Connection,
    pub disk: disk::Disk,
}
```

On desktop this works like `#[aktor]`. In the browser the page just needs the calls and an empty `Store` so you only compile SQLite in the worker.

Put `#[aktor(worker)]` above any derives and on `impl Store` if it uses the fields.

```rust
#[derive(Er, Pak)]
pub struct SaveErr {
    pub key: String,
}

#[aktor(worker)]
pub async fn save(store: &Store, key: String, value: String) -> Result<(), (SaveErr, String)> {
    store.db.execute("INSERT OR REPLACE INTO preferences(key, value) VALUES (?, ?)", [&key, &value])
        .er(&key)?;

    Ok(())
}
```

Use `?` and `er_bail!` in `save`. They split the error into `SaveErr` and its report. On the page `.er(())?` keeps both.

Use `aktor::AktorMsg` for error text. A `msg: &'static str` won't derive `Pak`. `AktorMsg` is a `Cow<'static, str>` so `.er("Save the record")` works as usual.

## Open and close

Compile `open`, `close` and their imports only on desktop and in the worker. Imports for `save` can go inside the function.

```rust
#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
mod store;
```

[`Disk`](src/preferences/disk) opens a pool of OPFS files in the browser. We have to release them if opening or closing the database fails (on desktop `Disk::open` and `pause` do nothing).

```rust
pub async fn open(config: OpenConfig) -> ErResult<AktorOpened<Store, DbInfo>, OpenError> {
    let disk = Disk::open().await?;

    match open_db(&config.file) {
        Ok((db, opened)) => Ok(AktorOpened { state: Store { db, disk }, opened }),
        Err(error) => er_bail!(error, [disk.pause()]),
    }
}

#[derive(Er)]
pub struct CloseErr;
pub fn close(store: Store) -> ErResult<(), CloseErr> {
    let closed = store.db.close().er_val::<rusqlite::Error>(|(_, error)| error);

    er_all!((), [closed, store.disk.pause()]).map(drop)
}
```

## On desktop

Enable `tokio` for the thread and `transport` for `Pak` and the contract.

```rust
pub type Database = Aktor<Store>;

fn database(config: OpenConfig) -> impl AktorTryDefinition<(Database, DbInfo), OpenError> {
    AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::TryOpened(async move || open(config).await),
        end: close,
    }
}
```

## On the page

Enable `web_workers` and put the contract next to `Store` so you share it with the worker. `OpenConfig`, `DbInfo` and `OpenError` all need `#[derive(Pak)]`.

```rust
pub type Database = AktorWebWorker<Store>;

impl AktorWebWorkerContract for Store {
    type Config = OpenConfig;
    type Start = AktorWebWorkerStart::TryOpened<DbInfo, OpenError>;
}

fn database(config: OpenConfig) -> impl AktorTryDefinition<(Database, DbInfo), OpenError> {
    AktorWebWorkerNew::<Store> {
        name: "database".into(),
        program: "/worker.js".into(),
        config,
    }
}
```

[`/worker.js`](web/worker.js) loads the Wasm and calls `start_worker()` (the bindings don't call it for you).

Before `start` the page checks the contract and the functions it needs. Extra functions are fine. See [several workers](#several-workers) to keep SQLite out of the other workers.

`AktorWebWorkerNew` has room for 64 queued calls by default. Change it with `.capacity(16)`. Pushes and `.latest()` don't count.

## Start the app

`app.start` returns the handle and `DbInfo` with the saved volume, or `OpenError` and the report.

```rust
struct App {
    db: Database,
    opened: DbInfo,
}

#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorMainStarting) -> ErResult<App, BootErr> {
    let config = OpenConfig { file: "main.sqlite".into() };
    let (db, opened) = app.start(database(config), ()).await.er("open the database")?;

    Ok(App { db, opened })
}

let app = aktor_main(AktorMainSetup {
    start: boot,
    on_failure: Box::new(|(_, report)| log::error!("{report}")),
    on_close: Box::new(|closed| if let Err((_, report)) = closed { log::error!("{report}") }),
    grace: AktorLimit::For(Duration::from_secs(5)),
    process: AktorProcess::KeepRunning,
}).await.er(())?;

save(&app.db, "volume".into(), "0.7".into()).await.er(())?;
```

## In the worker

Enable `aktor/web_worker_server` in your `worker` feature. The page passes `OpenConfig` to `open` (leave the argument out for `type Config = ()`).

```rust
#[wasm_bindgen]
pub async fn start_worker() -> Result<(), JsValue> {
    aktor_serve::<Store>(AktorServe {
        start: open,
        end: close,
    }).await.er_report()?;

    Ok(())
}
```

### Other starts

`AktorWebWorkerStart` uses the same names as `AktorStart` on desktop.

- `Ready` for `open` returning the store directly and `database` returning `impl AktorDefinition<Database>`
- `Try<OpenError>` for `Ok(store)` and `impl AktorTryDefinition<Database, OpenError>`
- `Opened<DbInfo>` for `AktorOpened { state, opened }` and `impl AktorDefinition<(Database, DbInfo)>`

If `open` can't fail (`Ready` or `Opened`) leave the `.er("open the database")?` off `app.start(..).await`.

If you have two roles on the same store wrap `AktorWebWorkerNew` and `AktorServe` in `AktorRole { role: Archive, actor: .. }` and use `#[aktor(worker, role = Archive)]` on the queries.

## Shutdown

Use `aktor_runner(&app, setup)` if you can lose a worker like the archive indexer and keep going.

`app.close_now().await` stops runners first and main actors in reverse start order. At the deadline aktor terminates remaining Web Workers and can skip `close`.

By default a panic kills the worker before `close`. To run `close` after a call panics build with `RUSTC_BOOTSTRAP=1`, `RUSTFLAGS='-C panic=unwind'` and `-Zbuild-std=std,panic_unwind`. Out of memory, stack overflow and uncaught JS exceptions kill the worker either way.

Don't wait for `end` to save edits, closing the tab can kill the worker.

## Build

Install the `wasm32-unknown-unknown` target and match `wasm-bindgen-cli` to `wasm-bindgen` in Cargo.lock. Run this from the repo root.

```sh
bash integrations/worker/build.sh
```

For unwinding use `PANIC=unwind bash integrations/worker/build.sh`. Serve `integrations/worker/web`.

## Several workers

Give each worker a Cargo feature that enables `worker`.

```toml
[features]
page = ["aktor/web_workers"]
worker = ["aktor/web_worker_server", "dep:rusqlite"]
storage-worker = ["worker"]
counter-worker = ["worker"]
```

Every worker compiles `mod store` so put its dependencies in `worker`. Without `SERVED` the counter links SQLite as well (debug builds warn in the console).

```rust
impl AktorWebWorkerContract for Store {
    type Config = OpenConfig;
    type Start = AktorWebWorkerStart::TryOpened<DbInfo, OpenError>;

    const SERVED: bool = cfg!(feature = "storage-worker");
}
```

Build each worker with its own feature (`--no-default-features --features storage-worker`) and `--target-dir` or Cargo rebuilds the dependencies every time.

Only enable `web_workers` on the page, it conflicts with `web_worker_server` in the worker.

[The store](src/preferences/store.rs)

[Its types and contract](src/preferences/mod.rs)
