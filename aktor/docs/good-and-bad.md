# Good and bad

## Don't wrap `#[aktor]` functions

Put `#[aktor]` on the query itself. You can call the same function with `&Connection` or a handle.

```rust,ignore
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

Drop can't await the saves in `end`. Call `close_now()` from your quit handler and let `aktor_run` wait in `main`.

```rust,ignore
// Bad
on_quit(move || drop(app));

// Good
let quitting = app.clone();
on_quit(move || {
    drop(quitting.close_now());
});

aktor_run(app, run).await.er(())?;
```

## Don't call your own handle inside a query

```rust,ignore
// Bad, queues behind the query that's waiting for it
insert_user(&handle, "Katten".into()).await?;

// Good
insert_user(db, "Katten".into()).await?;
```

In `end` use the state directly, your mailbox is already closed.

## Order matters when one actor flushes into another

Start the database first so the writer can still call it in `end`. Actors close in reverse start order. Use `AktorLimit::Wait` if you want to give the writer as long as it needs.

```rust,ignore
// Bad
let writer = aktor_start(&app, writer).await.er("start the writer")?;
let database = aktor_start(&app, database).await.er("open the database")?;

// Good
let database = aktor_start(&app, database).await.er("open the database")?;
let writer = aktor_start(&app, writer(database.clone())).await.er("start the writer")?;
```

## Don't throw a crash away

With `OnlyWithOwner` we can drop the handle here. We still need to hear about a failed save.

```rust,ignore
// Bad, with `OwnerGoesOn` this throws away the save error
aktor_thread(&app, setup, move |_| save(notes), |_| {});

// Good
aktor_thread(&app, setup, move |_| save(notes), AktorToApp);
```

## Don't sleep where nobody can wake you

```rust,ignore
// Bad, stopping during the sleep still runs another sync
let sync = aktor_thread(&app, setup, move |stop| while !stop.is_stopping() {
    thread::sleep(Duration::from_secs(60));
    sync_notes(&server);
}, AktorToApp);

// Good
let sync = aktor_thread(&app, setup, move |_| while aktor_sleep(Duration::from_secs(60)) {
    sync_notes(&server);
}, AktorToApp);
```

## Don't block a call with an endless loop

```rust,ignore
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

## Give each connection its own runner

A disconnect you return as `Err` from a call only fails that call. A panic closes the actor's owner.

```rust,ignore
// Bad, a panic in this actor closes the whole app
let connection = aktor_start(&app, connection).await.er("connect")?;

// Good
let runner = aktor_runner(AktorRunnerSetup::InApp { app: &app, on_close: AktorOnClose::ToApp });

match aktor_start(runner, connection).await {
    Ok(connection) => serve_connection(connection).await,
    Err((_, report)) => eprintln!("Couldn't open the connection: {report}"),
}
```

## Don't check whether the app is still open before calling

```rust,ignore
// Bad, the app could start closing right after this check anyway
if app.is_closed() {
    return Err(SaveError::DatabaseGone);
}

insert_user(&users, name).await?;

// Good
insert_user(&users, name).await?;
```

## Skip old previews

```rust,ignore
// Bad, we wait for every picture even if the text has changed
let picture = render_preview(&renderer, text).await;

// Good
typed.send(text);

if let Some(picture) = newest.take() {
    show(picture);
}
```

For a renderer you already have on an actor, use `render_preview::latest(&renderer)`. Keep the ordinary call for Export, where you want the file for that exact text.
