# Browser SQLite (Web Workers)

You can run SQLite in a Web Worker so it doesn't block the UI thread, using the same `#[aktor]` functions as native code.

Keep the contract next to the database state so the page and worker share it. Derive `AktorData` on the types you send across.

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
#[derive(Er, AktorData)]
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

Enable `wasm_browser_workers` and start the worker with its contract and config.

```rust
let (db, opened) = aktor_start(AktorSetup {
    actors: AktorWorkerNew::<MainDb> {
        name: "database".into(),
        program: "/worker.js".into(),
        stuck: AktorStuck::Kill,
        config,
        options: AktorWorkerOptions {
            max_outstanding_calls: 32,
            max_outstanding_bytes: 4 * 1024 * 1024,
        },
    },
    on_close: |report| log(report),
    grace: Duration::from_secs(5),
}).await.er(())?;

save(&db, "volume".into(), "0.7".into()).await.er(())?;
```

`/worker.js` is [a few lines of your own](web/worker.js) that load the worker's Wasm and start it, the file from `wasm-bindgen` doesn't do that by itself.

You get the typed `SaveErr` and its report back on the page. With `.er(())?` you keep both. Use `AktorMsg` instead of `&'static str` for text in those errors since you need to own it on the page.

## In the worker

Enable `wasm_browser_worker_server` and open SQLite in `start`. The connection stays in the worker and you get `ready` back as `opened` on the page (match `AktorStartError::Application(error)` for `OpenErr` on failure).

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

With `type Ready = ();` you can use `AktorStart::Try` and just return the state. Mismatched builds fail before `start` runs.

## Shutdown

You can start optional workers with `aktor_run(&db, setup)` so an archive indexer can go down while the database stays up.

With `db.close_now().await` you stop live runners first, then main actors in reverse order. At each worker's `grace`, `AktorStuck::Kill` terminates it and `AktorStuck::Leave` waits up to the group deadline.

Closing the tab can kill every worker without running `end`, so save edits when they're made.

## Build

You'll need the `wasm32-unknown-unknown` target and `wasm-bindgen-cli` matching the `wasm-bindgen` version in `integrations/Cargo.lock`. Build both from the repo root.

```sh
bash integrations/worker/build.sh
```

Then serve `integrations/worker/web`.

If several workers share a crate, give each worker build its own `--target-dir` and `RUSTFLAGS='--cfg aktor_serve="Connection"'` so it only links that state's call bodies (leave the flag off the page build).

[SQLite example](src/browser.rs)
