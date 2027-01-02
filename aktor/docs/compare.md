# Compare

## Queries as functions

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

With Aktor the function takes a `rusqlite::Connection` by reference.

```rust
#[aktor]
pub fn cat(connection: &Connection, name: String) -> rusqlite::Result<i64> {
    connection.execute("INSERT INTO cat (name) VALUES (?)", [name])?;

    Ok(connection.last_insert_rowid())
}
```

In a transaction it's just `post::cat(&transaction, name).await?`. With tokio-rusqlite you'd pull the SQL into its own function and call it from the closure and the transaction.

## Performance

A SQL query or network call can hide the cost of sending a message. The counter benchmarks do almost nothing in the actor so you can see that cost.

Native timings are from a Core Ultra 9 285H running Linux. In the round trip benchmarks the actor and its one caller share a core. You can run them yourself from [extras](../../extras/README.md).

### Direct state

When you already have the state, `step(&mut state, 1).await` adds one to the counter without allocating.

```text
Handwritten function        0.3 ns     0 allocations
step                        1.7 ns     0 allocations
```

### Native tasks

Each call increments a counter and returns the new value.

```text
Handwritten local task      176 ns     1 allocation
Handwritten task            178 ns     1 allocation
Aktor TokioLocal            190 ns     2 allocations
Actify                      227 ns     4 allocations
Aktor TokioTask             250 ns     2 allocations
Aktor TokioTask runner      299 ns     2 allocations
Kameo                       377 ns     5 allocations
```

What one idle counter keeps on the heap after its first call, averaged over 1,000 counters. Each queue has room for 100 messages (64 for Kameo).

```text
Handwritten task    1.3 KB
Aktor TokioTask     4.1 KB
Aktor TokioLocal    4.6 KB
Kameo               5.7 KB
Actify              7.9 KB
```

### Dedicated threads

```text
Handwritten thread         1.52 µs
Aktor TokioThread          1.63 µs
Aktor StdThread            1.66 µs
```

### Browser workers

One round trip in Chromium 153. With shared Wasm memory you get the same `Vec` allocation back. The other workers have their own heaps, so the timings include moving the data between heaps.

#### 1 MiB of bytes

```text
Shared Wasm thread        0.009 ms
pakke                     0.313 ms
Leptos transferable       1.489 ms
Leptos                    3.433 ms
Gloo                      3.542 ms
Yew                       3.610 ms
```

With Leptos transferable the buffer moves without a copy. You still copy the Rust bytes in and out of it on both sides.

#### 10,485 records

Each record has an ID and two strings.

```text
Shared Wasm thread        0.009 ms
pakke                     1.457 ms
Yew                       3.380 ms
Gloo                      3.668 ms
Leptos                   22.660 ms
```

#### 8 bytes

9 µs on the shared Wasm thread, 16 to 27 µs for the others in varying order.

### aktor-remote

An 8 byte echo on loopback took 6.8 µs over TCP and 5.6 µs over a Unix socket. A 2 MiB patterned echo over TCP took 2.1 ms round trip on one core.

### Versions

Actify 0.9.1, Kameo 0.22.2, gloo-worker 0.7.0, yew-agent 0.5.0 and leptos_workers 0.3.0.
