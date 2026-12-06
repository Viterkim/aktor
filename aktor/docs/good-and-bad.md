# Good and bad

Mistakes that compile fine and only bite you at runtime. If you catch yourself writing a wrapper or helper around aktor, aktor is probably missing something, so tell us instead of living with it.

## Don't wrap `#[aktor]` functions

```rust
// Bad, a wrapper per function just to reach storage through the handle
#[aktor]
pub async fn load_user_on(db: &Connection, id: u64) -> rusqlite::Result<User> {
    storage::load_user(db, id).await
}

// Good, the storage function is the actor function
#[aktor]
pub async fn load_user(db: &Connection, id: u64) -> rusqlite::Result<User> {
    ..
}

let user = load_user(&database, id).await?;
```

The storage crate keeps calling it with `db`, and the app calls the exact same function with the handle.

## Dropping `app` doesn't close it

```rust
// Bad, dropping an app handle leaves the database running
let (app, _) = aktor_start(setup).await?;
let storage = Storage { database: app.clone() };
on_quit(move || drop(app));

// Good, the quit handler starts cleanup even while storage holds its clone
let (app, _) = aktor_start(setup).await?;
let storage = Storage { database: app.clone() };
on_quit(move || {
    app.close_now();
});
```

Drop can't await your `end` saves, so dropping a clone of `app` leaves main running. Call `close_now()` when you want the app to shut down.

## Don't call your own handle inside a query

```rust
// Bad, queues behind the query that's waiting for it
insert_user(&handle, "Katten".into()).await?;

// Good, pass the connection the query already has
insert_user(db, "Katten".into()).await?;
```

Inside `end`, your own mailbox has already closed too, so do the last write on the state passed into `end`.

## Order matters when one actor flushes into another

```rust
// Bad, the database closes before the writer flushes
actors: (writer, database),

// Good, the writer can still call the database from end
actors: (database, writer),
```

Actors close in reverse start order. If quitting needs to wait for the writer's last write, use `AktorStuck::Leave` so the database stays open until the writer finishes or the group hits its hard deadline.

## Don't throw away `on_close`

```rust
// Bad, a runner nobody waits on loses its only chance to tell you why it ended
on_close: |_| {},

// Good, a failed save still reaches the log after the player window closes
on_close: |report| {
    if report.failed() {
        eprintln!("{report}");
    }
},
```

## Don't block a call with an endless loop

```rust
// Bad, every other call queues behind a refresh loop that never returns
#[aktor]
async fn start_refresh(db: &mut Database) {
    refresh_loop(db.client.clone()).await;
}

// Good, the actor can keep answering calls while the refresh runs
#[aktor]
async fn start_refresh(db: &mut Database) {
    aktor_spawn(refresh_loop(db.client.clone()), AktorJob::DropAtStop);
}
```

## Connections belong in runners, not main

```rust
// Bad, a lost connection takes down the database too
actors: (database, connection),

// Good, the owner can start another connection while the database keeps serving
let (app, _) = aktor_start(database_setup).await?;
match aktor_run(&app, connection_setup).await {
    Ok((connection, _)) => serve_connection(connection).await,
    Err((_, report)) => eprintln!("Couldn't open the connection: {report}"),
}
```

## Don't check whether main is still alive before calling

```rust
// Bad, the app could start closing right after this check anyway
if app.wait_until_closed().now_or_never().is_some() {
    return Err(SaveError::DatabaseGone);
}
insert_user(&app, name).await?;

// Good, just call it and handle the error the insert can actually return
insert_user(&app, name).await?;
```
