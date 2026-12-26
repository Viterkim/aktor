# Browser SQLite (Web Workers)

You can run SQLite in a Web Worker so it doesn't block the UI thread, using the same store and `#[aktor]` functions as on desktop.

```rust
use aktor::*;
use er::*;

#[aktor(worker)]
pub struct Store {
    pub db: Connection,
    pub disk: Disk,
}

pub async fn open(config: OpenConfig) -> ErResult<AktorOpened<Store, DbInfo>, OpenError> {
    let disk = Disk::open().await?;

    match open_db(&config.file) {
        Ok((db, ready)) => Ok(AktorOpened { state: Store { db, disk }, opened: ready }),
        Err(error) => er_bail!(error, [disk.pause()]),
    }
}

pub fn close(store: Store) -> ErResult<(), CloseErr> {
    // ...
}
```

In the browser SQLite works on a pool of OPFS files you have to open first and let go of at the end. On desktop there's nothing to do, so `Disk` is [two small structs with the same functions](src/preferences/disk) and nothing above it has to know where it runs.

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

A worker can only send your error and its report, so `save` returns the pair. `?` and `er_bail!` split into it by themselves in there, you write the body like any other.

On desktop `#[aktor(worker)]` is a plain `#[aktor]`. The page only compiles the call, and its `Store` is an empty type with the same name, so SQLite stays out of it. Put `#[aktor(worker)]` above the struct's derives, and on an `impl Store` with your own methods, so the page leaves those out too.

`open` and `close` use the fields and the page has none, so they go in a module it doesn't compile. `worker` is your own feature that turns on `aktor/web_worker_server`.

```rust
#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
mod store;
```

Imports only the bodies use go inside them, or behind the same cfg.

On desktop the store gets a thread.

```rust
// #[cfg(not(target_family = "wasm"))]
pub type Database = Aktor<Store>;

fn database(config: OpenConfig) -> impl AktorTryDefinition<(Database, DbInfo), OpenError> {
    AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread { stuck: AktorStuck::Leave },
        start: AktorStart::TryOpened(async move || open(config).await),
        end: close,
    }
}
```

## On the page

In the browser it gets a worker. Enable `web_workers` on the page and write a contract next to the store. The page and worker share it and desktop doesn't mind it, only there you turn on aktor's `transport` feature, `Pak` and the contract come from that. Derive `Pak` on the config, ready payload and errors that cross the worker boundary.

```rust
// #[cfg(target_family = "wasm")]
pub type Database = AktorWebWorker<Store>;

impl AktorWebWorkerContract for Store {
    type Config = OpenConfig;
    type Start = AktorWebWorkerStart::TryOpened<DbInfo, OpenError>;
}

fn database(config: OpenConfig) -> impl AktorTryDefinition<(Database, DbInfo), OpenError> {
    AktorWebWorkerNew::<Store> {
        name: "database".into(),
        program: "/worker.js".into(),
        stuck: AktorStuck::Leave,
        config,
    }
}
```

With more than one worker in the crate the contract needs [one more line](#several-workers), or all of them carry SQLite.

64 calls can wait in line like on desktop, put `.capacity(16)` behind the struct to change it. For two workers with the same store, put `AktorRole { role: Archive, actor: .. }` around both the `AktorWebWorkerNew` and the `AktorServe`, and use `#[aktor(worker, role = Archive)]` on its functions.

Before `start` runs, the page checks that the worker supports its contract and calls. The worker can have extra functions.

The rest of your app is the same on both again.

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
    grace: Duration::from_secs(5),
    process: AktorProcess::KeepRunning,
}).await.er(())?;

save(&app.db, "volume".into(), "0.7".into()).await.er(())?;
```

`/worker.js` is [a few lines of your own](web/worker.js) that load the worker's Wasm and start it, the file from `wasm-bindgen` doesn't do that by itself.

The worker sends back the typed `SaveErr` and its report. When the page calls `.er(())?`, er keeps both.

Text in those errors has to be owned too, so er's usual `msg: &'static str` won't derive `Pak`. Use `aktor::AktorMsg` there, it's a `Cow<'static, str>` that `.er("Save the record")` fills like before.

## In the worker

Enable `web_worker_server` and give it the same `open` and `close`. `open` gets the `config` from the page, or nothing when `Config` is `()`. The store stays in the worker and you get `ready` back as `opened` in `boot`. On failure `app.start` gives you the `OpenError` and its report.

```rust
aktor_serve::<Store>(AktorServe {
    start: open,
    end: close,
})
.await.er(())?;
```

When you only need the handle, put `type Start = AktorWebWorkerStart::Try<OpenError>;` in the contract and return `Ok(store)` from `open`. Then you get `let db = app.start(database(config), ()).await.er("open the database")?;`, and `database` returns `impl AktorTryDefinition<Database, OpenError>`.

When startup can't fail, use `AktorWebWorkerStart::Opened<DbInfo>` for `AktorOpened { state, opened: ready }` or `AktorWebWorkerStart::Ready` for just the store. Drop the `ErResult` and `Ok` in `open`, and `app.start(database(config), ()).await` gives you `(db, opened)` or just `db`. `database` returns `impl AktorDefinition<(Database, DbInfo)>` or `impl AktorDefinition<Database>` then. On desktop you write the same names on `AktorStart`.

## Shutdown

You can start optional workers with `aktor_runner(&app, setup)` so an archive indexer can go down while the database stays up.

With `app.close_now().await` you stop live runners first, then main actors in reverse order. At the grace, `AktorStuck::Cancel` terminates it and `AktorStuck::Leave` waits until there's only time left for `on_close`.

A panic takes the worker with it before it gets to `close`. Built with `RUSTC_BOOTSTRAP=1`, `RUSTFLAGS='-C panic=unwind'` and `-Zbuild-std=std,panic_unwind` it closes the database after a panic too, like on desktop. Running out of memory, a stack overflow and an exception from JS that you didn't catch still take the worker.

Closing the tab can kill every worker without running `end`, so save edits when they're made.

## Build

You'll need the `wasm32-unknown-unknown` target and `wasm-bindgen-cli` in the same version as the `wasm-bindgen` in your `Cargo.lock`. This builds our example from the repo root.

```sh
bash integrations/worker/build.sh
```

Then serve `integrations/worker/web`.

## Several workers

When several workers share a crate, each one gets a Cargo feature that turns on `worker`.

```toml
[features]
page = ["aktor/web_workers"]
worker = ["aktor/web_worker_server", "dep:rusqlite"]
storage-worker = ["worker"]
counter-worker = ["worker"]
```

Every worker compiles the whole crate, `mod store` too, so what your states need goes in `worker`. Say in each contract which worker it's for, and only that one carries its functions and what they use.

```rust
impl AktorWebWorkerContract for Store {
    type Config = OpenConfig;
    type Start = AktorWebWorkerStart::TryOpened<DbInfo, OpenError>;

    const SERVED: bool = cfg!(feature = "storage-worker");
}
```

Without that line the counter carries SQLite too, a debug build tells you in the console. Build each one with `--no-default-features --features storage-worker` and its own `--target-dir`, or they rebuild each other's crates every time.

Only the page can turn on `page`. When a library both sides use turns on `web_workers`, the worker build has both roles and stops with an error.

[The store](src/preferences/store.rs)

[Its types and contract](src/preferences/mod.rs)
