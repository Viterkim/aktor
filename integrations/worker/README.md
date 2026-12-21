# Browser SQLite (Web Workers)

You can run SQLite in a Web Worker so it doesn't block the UI thread, using the same `#[aktor]` functions as native code.

Keep the contract next to the database state so the page and worker share it, and derive `Pak` on the config, ready payload and errors that cross the worker boundary.

```rust
use aktor::*;
use er::*;

struct MainDb;
impl AktorWorkerContract for MainDb {
    type State = Connection;
    type Role = MainDb;
    type Config = OpenConfig;
    type Ready = Opened;
    type StartError = OpenErr;
}
```

Use `type Role = ();` for plain `#[aktor]` functions, or a role type when two workers share a state type.

```rust
#[derive(Er, Pak)]
struct SaveErr {
    key: String,
}

#[aktor(worker, role = MainDb)]
async fn save(db: &Connection, key: String, value: String) -> Result<(), (SaveErr, String)> {
    db.execute("INSERT OR REPLACE INTO preferences(key, value) VALUES (?, ?)", [&key, &value])
        .er(&key)?;

    Ok(())
}
```

With `#[aktor(worker)]` you only compile the call on the page. You still need the state type there (an empty `enum Connection {}` is enough). Keep worker imports inside the body or behind the worker feature.

## On the page

Enable `wasm_browser_workers` on the page. Before `start` runs, the page checks that the worker supports its contract and calls. The worker can have extra functions.

```rust
struct App {
    db: AktorWorker<MainDb>,
    opened: Opened,
}

#[derive(Er)]
struct BootErr(&'static str);

async fn boot(app: &AktorMainStarting) -> ErResult<App, BootErr> {
    let db = AktorWorkerNew::<MainDb> {
        name: "database".into(),
        program: "/worker.js".into(),
        stuck: AktorStuck::Kill,
        config: OpenConfig { file: "main.sqlite".into() },
        options: AktorWorkerOptions {
            max_outstanding_calls: 32,
            max_outstanding_bytes: 4 * 1024 * 1024,
        },
    };
    let (db, opened) = app.start(db.opened(), ()).await.er("open the database")?;

    Ok(App { db, opened })
}

let app = aktor_main(AktorMainSetup {
    start: boot,
    on_close: |report| log(report),
    grace: Duration::from_secs(5),
}).await.er(())?;

save(&app.db, "volume".into(), "0.7".into()).await.er(())?;
```

`/worker.js` is [a few lines of your own](web/worker.js) that load the worker's Wasm and start it, the file from `wasm-bindgen` doesn't do that by itself.

The worker sends back the typed `SaveErr` and its report. When the page calls `.er(())?`, er keeps both.

Text in those errors has to be owned too, so er's usual `msg: &'static str` won't derive `Pak`. Use `aktor::AktorMsg` there, it's a `Cow<'static, str>` that `.er("Save the record")` fills like before.

## In the worker

Enable `wasm_browser_worker_server` and open SQLite in `start`. The connection stays in the worker and you get `ready` back as `opened` in `boot`. On failure `app.start` gives you the `OpenErr` and its report.

```rust
aktor_serve::<MainDb>(|config| {
    AktorServe {
        start: AktorStart::TryOpened(async move || -> ErResult<_, OpenErr> {
            let (db, opened) = opening(config).await?;

            Ok(AktorReady { state: db, ready: opened })
        }),
        end,
    }
})
.await.er(())?;
```

With `type Ready = ();` you can use `AktorStart::Try` and just return the state. On the page you then leave out `.opened()` and get just the worker, `let db = app.start(db, ()).await.er("open the database")?;`.

## Shutdown

You can start optional workers with `aktor_runner(&app, setup)` so an archive indexer can go down while the database stays up.

With `app.close_now().await` you stop live runners first, then main actors in reverse order. At each worker's `grace`, `AktorStuck::Kill` terminates it and `AktorStuck::Leave` waits up to the group deadline.

Closing the tab can kill every worker without running `end`, so save edits when they're made.

## Build

You'll need the `wasm32-unknown-unknown` target and `wasm-bindgen-cli` matching the `wasm-bindgen` version in `integrations/Cargo.lock`. Build both from the repo root.

```sh
bash integrations/worker/build.sh
```

Then serve `integrations/worker/web`.

If several workers share a crate, give each worker build its own `--target-dir` and `RUSTFLAGS='--cfg aktor_serve="Connection"'` so it only links that state's call bodies (leave the flag off the page build).

[SQLite example](src/browser.rs)
