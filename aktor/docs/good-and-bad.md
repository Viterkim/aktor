# Good and bad

## Don't wrap `#[aktor]` functions

Put `#[aktor]` on the query itself. You can call the same function with `&Connection` or a handle.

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

## Dropping `app` doesn't close it

Drop can't await the saves in `end`. Call `close_now()` from your quit handler and wait in `main`.

```rust
// Bad
on_quit(move || drop(app));

// Good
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

In `end` use the state directly, your mailbox is already closed.

## Order matters when one actor flushes into another

Actors close in reverse start order. Use `AktorLimit::Wait` if you want to give the writer as long as it needs.

```rust
// Bad
let writer = app.start(writer, ()).await.er("start the writer")?;
let database = app.start(database, ()).await.er("open the database")?;

// Good
let database = app.start(database, ()).await.er("open the database")?;
let writer = app.start(writer, &database).await.er("start the writer")?;
```

## Don't throw a crash away

```rust
// Bad, with `OwnerGoesOn` this throws away the save error
aktor_thread(&app, setup, move |_| save(notes), |_| {});

// Good
aktor_thread(&app, setup, move |_| save(notes), AktorToApp);
```

## Don't sleep where nobody can wake you

```rust
// Bad, stopping during the sleep still runs another sync
aktor_thread(&app, setup, move |stop| while !stop.is_stopping() {
    thread::sleep(Duration::from_secs(60));
    sync_notes(&server);
}, AktorToApp);

// Good
aktor_thread(&app, setup, move |_| while aktor_sleep(Duration::from_secs(60)) {
    sync_notes(&server);
}, AktorToApp);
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
    aktor_spawn(refresh_loop(db.client.clone()), AktorAtStop::CanBeCut, AktorIfItEnds::OwnerGoesOn);
}
```

## Connections to someone else's server belong in runners

```rust
// Bad, a failed connection closes the app
let database = app.start(database, ()).await.er("open the database")?;
let connection = app.start(connection, ()).await.er("connect")?;

// Good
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

// Good
insert_user(&app, name).await?;
```
