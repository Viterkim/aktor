# Queries as functions

Put SQLite on its own thread and call your queries through an Aktor handle.

```rust
let id = post::cat(&database, "Bingo".into()).await?;
let cat = get::cat(&database, id).await?;
```

Go to `post::cat` and find the SQL. That's the bit i care about. Now try using that same insert inside a transaction.

With tokio-rusqlite you send a closure with [`call`](https://docs.rs/tokio-rusqlite/0.11.0/tokio_rusqlite/struct.Connection.html#method.call). Either the query can fail or the thread can already be closed.

```rust
pub async fn cat(
    database: &tokio_rusqlite::Connection,
    name: String,
) -> tokio_rusqlite::Result<i64> {
    database.call(move |connection| {
        connection.execute("INSERT INTO cat (name) VALUES (?)", [name])?;

        Ok(connection.last_insert_rowid())
    })
    .await
}
```

With Aktor, the function itself takes the SQLite connection.

```rust
#[aktor]
pub fn cat(connection: &Connection, name: String) -> rusqlite::Result<i64> {
    connection.execute("INSERT INTO cat (name) VALUES (?)", [name])?;

    Ok(connection.last_insert_rowid())
}
```

In a transaction it's just `post::cat(&transaction, name).await?`. With tokio-rusqlite you'd pull the SQL into its own function and call it from the closure and the transaction.
