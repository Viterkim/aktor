# Good and bad

Mistakes that compile fine and only bite you at runtime. If you catch yourself writing a wrapper or helper around aktor, aktor is probably missing something, so tell us instead of living with it.

## Don't wrap `#[aktor]` functions

```rust
// Bad
#[aktor]
pub async fn load_user_on(db: &Connection, id: u64) -> rusqlite::Result<User> {
    storage::load_user(db, id).await
}

// Good
#[aktor]
pub fn load_user(db: &Connection, id: u64) -> rusqlite::Result<User> {
    ..
}

let user = load_user(&database, id).await?;
```

You can keep calling it with `db` in the storage crate, and call the exact same function with the handle in the app.

## Dropping `app` doesn't close it

You can't await your `end` saves in `Drop`. Even dropping the last clone of `app` leaves main running.

```rust
// Bad
on_quit(move || drop(app));

// Good, `main` waits for it
let quitting = app.clone();
on_quit(move || {
    quitting.close_now();
});

app.closed().await.er(())?;
```

## Don't call your own handle inside a query

```rust
// Bad, queues behind the query that's waiting for it
insert_user(&handle, "Katten".into()).await?;

// Good
insert_user(db, "Katten".into()).await?;
```

Inside `end`, your own mailbox has already closed too, so do the last write on the state passed into `end`.

## Order matters when one actor flushes into another

```rust
// Bad, the database closes before the writer flushes
let writer = app.start(writer, ()).await.er("start the writer")?;
let database = app.start(database, ()).await.er("open the database")?;

// Good, the writer can still call the database from end
let database = app.start(database, ()).await.er("open the database")?;
let writer = app.start(writer, &database).await.er("start the writer")?;
```

Actors close in reverse start order. Use `AktorStuck::Leave` on the writer to keep the database open until the writer finishes or there's only time left for `on_close`. When it still hangs then, the database closes without it.

## Don't throw a crash away

```rust
// Bad, with `UntilDone` nobody hears that it failed
aktor_thread(&app, setup, move |_| save(notes), |_| {});

// Good, `on_failure` hears it when nobody asks for the `result()`
aktor_thread(&app, setup, move |_| save(notes), |went| went);
```

## Don't sleep where nobody can wake you

```rust
// Bad, a stop has to wait up to a minute for this
aktor_thread(&app, setup, move |stop| while !stop.is_stopping() {
    thread::sleep(Duration::from_secs(60));
    sync_notes(&server);
}, |went| went);

// Good
aktor_thread(&app, setup, move |stop| {
    while aktor_block_for(Duration::from_secs(60), stop.stopped()) == AktorWaited::TimedOut {
        sync_notes(&server);
    }
}, |went| went);
```

## Don't block a call with an endless loop

```rust
// Bad, every other call queues behind this one
#[aktor]
async fn start_refresh(db: &mut Database) {
    refresh_loop(db.client.clone()).await;
}

// Good
#[aktor]
fn start_refresh(db: &mut Database) {
    aktor_spawn(refresh_loop(db.client.clone()), AktorAtStop::CanBeCut);
}
```

## Connections to someone else's server belong in runners

```rust
// Bad, you lose the database too
let database = app.start(database, ()).await.er("open the database")?;
let connection = app.start(connection, ()).await.er("connect")?;

// Good, you can reconnect while the database stays up
let app = aktor_main(database_setup).await.er(())?;

match aktor_runner(&app, connection_setup).await {
    Ok(connection) => serve_connection(connection).await,
    Err((_, report)) => eprintln!("Couldn't open the connection: {report}"),
}
```

## Don't check whether main is still alive before calling

```rust
// Bad, the app could start closing right after this check anyway
if app.is_closed() {
    return Err(SaveError::DatabaseGone);
}

insert_user(&app, name).await?;

// Good, just handle the error the insert can actually return
insert_user(&app, name).await?;
```
