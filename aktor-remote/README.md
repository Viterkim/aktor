# Aktor remote

`aktor-remote` is remote IPC with the same patterns as normal `aktor`, letting one service own a resource while other processes call its functions over Unix sockets, TCP or UDP/uTP (Unix + Tokio).

```toml
[dependencies]
aktor = { version = "0.0.16", features = ["tokio"] }
aktor-remote = "0.0.16"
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

The socket is its own actor, right after the one it serves.

```rust
let socket = Address::Unix(aktor_remote::UnixListenerOptions { path: "/run/power.sock".into(), permissions: 0o600 });

let (app, _) = aktor_start(AktorSetup {
    actors: (
        power_setup,
        AktorNew {
            name: "power socket".into(),
            kind: AktorKind::TokioTask {
                stuck: AktorStuck::Kill,
                runtime: tokio::runtime::Handle::current(),
            },
            start: AktorStart::Try(async move |power: Aktor<PowerManager>| {
                aktor_remote::listen(socket, &power, ServerOptions {
                    max_frame: 4 * 1024 * 1024,
                    max_connections: core::num::NonZeroUsize::new(32).unwrap(),
                    io_timeout: Duration::from_secs(5),
                    on_client_error: |report| eprintln!("{report}"),
                }).await
            }),
            end: (),
        },
    ),
    on_close: |report| eprintln!("{report}"),
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::End,
    },
}).await?;
```

[Server example](../integrations/remote/src/bin/server.rs)

Every connected client queues work on the same actor. When the app closes the socket goes first, so calls that already got in still get their answers, and if the socket itself breaks the app closes like with any other main actor. What goes wrong with a single client (garbage, an old version, a cast that couldn't run) goes to `on_client_error` and the app keeps going.

In tests, put a `Preset` where `power_setup` is and take `power: Mock<PowerManager>` instead.

## Client

```rust
let socket = Address::Unix("/run/power.sock".into());
let power = Client::<PowerManager>::new(socket, ClientOptions {
    timeout: Duration::from_secs(5),
    retry_delay: Duration::from_millis(100),
    max_frame: 4 * 1024 * 1024,
})?;

let target = set_target(&power, 10).await?;
```

Calls return whatever your function returned, wrapped in `AktorDeliveryError` if delivery fails (check its `outcome` to see whether the call was refused, dropped, or might have run). A `#[aktor(latest)]` stream ends on delivery failure, so just open a new session on the same client.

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

The handshake checks the remote operations and `AktorData` layouts, so an old client gets refused instead of reading garbage. If you write an `AktorData` impl by hand, raise its `VERSION` when you change the format or a type inside it.
