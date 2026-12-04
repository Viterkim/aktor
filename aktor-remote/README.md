# Aktor remote

`aktor-remote` is remote IPC with the same patterns as normal `aktor`, letting one service own a resource while other processes call its functions over Unix sockets, TCP or UDP/uTP (Unix + Tokio).

```toml
[dependencies]
aktor = { version = "0.0.14", features = ["tokio"] }
aktor-remote = "0.0.14"
```

## Shared functions

Your `#[aktor(remote)]` functions can live in a shared crate that both the server and client depend on:

```rust
#[aktor(remote)]
pub async fn set_target(power: &mut PowerManager, target: i32) -> i32 {
    power.target = target;
    target
}
```

Your own arg and reply types just need `#[derive(AktorData)]`, and normal `#[aktor]` functions stay local only.

## Server

Start the actor and wait for it to open before accepting clients.

```rust
let (power, _) = aktor_start(AktorSetup {
    actors: power_setup,
    on_close: |report| eprintln!("{report}"),
    grace: aktor::AktorGrace {
        duration: Duration::from_secs(5),
        stuck: aktor::AktorGroupStuck::KeepRunning,
    },
}).await?;

let socket = Address::Unix(aktor_remote::UnixListenerOptions { path: "/run/power.sock".into(), permissions: 0o600 });
let server = Server::listen(socket, &power, ServerOptions {
    build: "power-v1".into(),
    max_frame: 4 * 1024 * 1024,
    max_connections: core::num::NonZeroUsize::new(32).unwrap(),
    shutdown_timeout: Duration::from_secs(5),
    io_timeout: Duration::from_secs(5),
}).await?;
```

[Server example](../integrations/remote/src/bin/server.rs)

Every connected client queues work on the same actor (or pass a testing `Mock` to the same listener). Call `server.shutdown().await?` before stopping the actor group so admitted work can finish.

## Client

```rust
let socket = Address::Unix("/run/power.sock".into());
let power = Client::<PowerManager>::new(socket, ClientOptions {
    build: "power-v1".into(),
    timeout: Duration::from_secs(5),
    retry_delay: Duration::from_millis(100),
    max_frame: 4 * 1024 * 1024,
})?;

let target = set_target(&power, 10).await?;
```

Calls return whatever your function returned, wrapped in `AktorDeliveryError` if delivery fails (check its `outcome` to see whether the call was refused, dropped, or might have run, and `failure_id` if the server's actor failed). A `#[aktor(latest)]` stream ends on delivery failure, so just open a new session on the same client.

The first call opens the connection. Each call gets one attempt with the timeout in `ClientOptions`. Give it more attempts when the operation is safe to repeat.

```rust
let target = set_target(&power, 10)
    .retry(AktorRetryOptions {
        attempts: core::num::NonZeroUsize::new(4).unwrap(),
        timeout: Duration::from_secs(5),
    })
    .await?;
```

`attempts` includes the first try, and a lost reply can mean the call already ran so retries might run it again (your function's own `Err` doesn't trigger a retry).

## TCP / UDP

For TCP you can pass `Address::Tcp("127.0.0.1:4700".parse()?)` on both sides, or `Address::Udp` for reliable ordered uTP (needs the `udp` feature). Neither TCP nor uTP has TLS or auth, and `UnixListenerOptions.permissions` sets the Unix socket and lock file mode.

The handshake checks the remote operations and derived `AktorData` layouts automatically. Bump `build` on both sides when you change a handwritten wire format.
