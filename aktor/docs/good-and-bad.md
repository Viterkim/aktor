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
pub async fn load_user(db: &Connection, id: u64) -> rusqlite::Result<User> {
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

// Good
on_quit(move || {
    app.close_now();
});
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

Actors close in reverse start order. Use `AktorStuck::Leave` on the writer to keep the database open until the writer finishes or the group hits its hard deadline.

## Don't throw away `on_close`

```rust
// Bad, you won't see why a runner ended if nobody waits on it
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
// Bad, every other call queues behind this one
#[aktor]
async fn start_refresh(db: &mut Database) {
    refresh_loop(db.client.clone()).await;
}

// Good
#[aktor]
async fn start_refresh(db: &mut Database) {
    aktor_spawn(refresh_loop(db.client.clone()), AktorJob::DropAtStop);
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
if app.wait_until_closed().now_or_never().is_some() {
    return Err(SaveError::DatabaseGone);
}

insert_user(&app, name).await?;

// Good, just handle the error the insert can actually return
insert_user(&app, name).await?;
```
