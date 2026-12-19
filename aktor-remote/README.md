# Aktor remote

With `aktor-remote` you can call an actor from another process over Unix sockets, TCP or UDP/uTP (Unix + Tokio).

```toml
[dependencies]
aktor = { version = "0.0.18", features = ["tokio"] }
aktor-remote = "0.0.18"
```

## Shared functions

Your `#[aktor(remote)]` functions can live in a shared crate that both the server and client depend on.

```rust
#[aktor(remote)]
pub async fn set_target(power: &mut PowerManager, target: i32) -> i32 {
    power.target = target;
    target
}
```

Your own arg and reply types just need `#[derive(AktorData)]`. Only functions marked `remote` are available over the socket.

## Server

Put the socket right after the actor it serves so the socket closes first. Call `listen` in the `start` of a `TokioTask` or `TokioThread`.

```rust
let socket = Address::Unix(UnixListenerOptions {
    path: "/run/power.sock".into(),
    permissions: 0o600,
});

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
                    max_connections,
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
}).await.er(())?;

app.close_with(tokio::signal::ctrl_c().await).await;
```

[Server example](../integrations/remote/src/bin/server.rs)

Every connected client queues work on the same actor. You see individual client errors in `on_client_error`. A broken listening socket closes the app.

In tests, put a `Preset` where `power_setup` is and take `power: Mock<PowerManager>` instead.

## Client

```rust
let socket = Address::Unix("/run/power.sock".into());
let power = Client::<PowerManager>::new(socket, ClientOptions {
    timeout: Duration::from_secs(5),
    retry_delay: Duration::from_millis(100),
    max_frame: 4 * 1024 * 1024,
}).er(())?;

let target = set_target(&power, 10).await.er(())?;
```

You connect on the first call. You get your function's result inside `Result<_, (AktorDeliveryError, String)>`. Check `error.outcome` to see whether the call was refused, dropped, or might have run.

A `#[aktor(remote, latest)]` stream ends on delivery failure, so just open a new session on the same client.

[Client example](../integrations/remote/src/bin/client.rs)

### Retries

You get one attempt with the timeout in `ClientOptions`. Only retry operations you can safely repeat. A lost reply can mean the call already ran.

```rust
let target = set_target(&power, 10)
    .retry(AktorRetryOptions {
        attempts,
        timeout: Duration::from_secs(5),
    })
    .await
    .er(())?;
```

Use `NonZeroUsize` for both `attempts` and `max_connections`. `attempts` includes the first try and the timeout is per attempt. Your function's own `Err` doesn't trigger a retry.

## TCP / UDP

For TCP you can pass `Address::Tcp("127.0.0.1:4700".parse()?)` on both sides, or `Address::Udp` for reliable ordered uTP (needs the `udp` feature). Neither TCP nor uTP has TLS or auth, and `UnixListenerOptions.permissions` sets the Unix socket and lock file mode.

Both sides must agree on the remote operations and `AktorData` layouts. When you write an `AktorData` impl by hand, bump its `VERSION` whenever you change the format or a type inside it.
