# Aktor remote

`aktor-remote` is remote IPC with the same patterns as normal `aktor`, letting one service own a resource while other processes call its functions over Unix sockets, TCP or UDP/uTP (Unix + Tokio).

```toml
[dependencies]
aktor = { version = "0.0.19", features = ["tokio"] }
aktor-remote = "0.0.19"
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

Your own arg and reply types just need `#[derive(Pak)]`, and normal `#[aktor]` functions stay local only.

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

Calls return whatever your function returned, wrapped in `Result<_, (AktorDeliveryError, String)>`. Check `error.outcome` to see whether the call was refused, dropped, or might have run.

A `#[aktor(remote, latest)]` stream ends on delivery failure, so just open a new session on the same client.

[Client example](https://github.com/Viterkim/aktor/blob/main/integrations/remote/src/bin/client.rs)

### Retries

The first call opens the connection. Each call gets one attempt with the timeout in `ClientOptions`. Give it more attempts when the operation is safe to repeat. `attempts` is a `NonZeroUsize`, like `max_connections` on the server.

```rust
let target = set_target(&power, 10)
    .retry(AktorRetryOptions {
        attempts,
        timeout: Duration::from_secs(5),
    })
    .await
    .er(())?;
```

`attempts` includes the first try and the timeout is per attempt. After a timeout or a lost reply the call may have run already or still be running. Your function's own `Err` doesn't trigger a retry.

## Server

Start the socket right after the actor it serves so the socket closes first. The actor you serve needs its own thread, like a `TokioThread`, and the socket is a `TokioTask` or `TokioThread` with `listen` in its `start`.

```rust
#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorMainStarting) -> ErResult<(), BootErr> {
    let power = app.start(power_actor, ()).await;

    let address = Address::Unix(UnixListenerOptions {
        path: "/run/power.sock".into(),
        permissions: 0o600,
    });
    let socket = AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Kill,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Try(async move |power: Aktor<PowerManager>| {
            aktor_remote::listen(address, &power, ServerOptions {
                max_frame: 4 * 1024 * 1024,
                max_connections,
                io_timeout: Duration::from_secs(5),
                on_client_error: |report| eprintln!("{report}"),
            }).await
        }),
        end: (),
    };
    app.start(socket, &power).await.er("open the socket")?;

    Ok(())
}

let app = aktor_main(AktorMainSetup {
    start: boot,
    on_close: |report| eprintln!("{report}"),
    grace: AktorGrace {
        duration: Duration::from_secs(5),
        process: AktorProcess::End,
    },
}).await.er(())?;

app.close_with(tokio::signal::ctrl_c().await).await;
```

[Server example](https://github.com/Viterkim/aktor/blob/main/integrations/remote/src/bin/server.rs)

Every connected client queues work on the same actor (or pass a testing `Mock` to the same listener). Client errors go to `on_client_error`. A broken listening socket closes the app.

## TCP / UDP

For TCP you can pass `Address::Tcp("127.0.0.1:4700".parse()?)` on both sides, or `Address::Udp` for reliable ordered uTP (needs the `udp` feature). Neither TCP nor uTP has TLS or auth, and `UnixListenerOptions.permissions` sets the Unix socket and lock file mode.

The handshake checks the client's remote operations and derived `Pak` layouts automatically. Bump `Pak::VERSION` on both sides when you change a handwritten wire format or a type inside it.
