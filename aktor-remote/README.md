# Aktor remote

`aktor-remote` is remote IPC with the same patterns as normal `aktor`, letting one service own a resource while other processes call its functions over Unix sockets, TCP or UDP/uTP with Tokio.

```toml
[dependencies]
aktor = { version = "0.0.20", features = ["tokio"] }
aktor-remote = "0.0.20"
```

## Shared functions

Your `#[aktor(remote)]` functions can live in a shared crate that both the server and client depend on, together with the struct they work on.

```rust
#[aktor(remote)]
pub struct PowerManager {
    port: Box<dyn serialport::SerialPort>,
    target: i32,
}

#[aktor(remote)]
pub async fn set_target(power: &mut PowerManager, target: i32) -> i32 {
    power.target = target;
    target
}
```

Your own arg and reply types just need `#[derive(Pak)]`, and normal `#[aktor]` functions stay local only.

## Client

```rust
let socket = AktorAddress::Unix("/run/power.sock".into());
let power = AktorClient::<PowerManager>::new(socket, AktorClientOptions {
    timeout: Duration::from_secs(5),
    retry_delay: Duration::from_millis(100),
    max_idle: 1,
    compress: false,
    max_frame: aktor_remote::MAX_FRAME,
}).er(())?;

let target = set_target(&power, 10).await.er(())?;
```

The first call opens the connection. Each idle connection takes a server slot, so set `max_idle` to 0 to release it after each call.

Calls return whatever your function returned, wrapped in `Result<_, (AktorDeliveryError, String)>`. A function returning `Result<T, E>` gives you `Result<Result<T, E>, (AktorDeliveryError, String)>`. `error.outcome` is `NeverRan` or `MayHaveRun`, and `error.cause` is what went wrong.

```rust
if let Err((error, _)) = set_target(&power, 10).await
    && error.cause == AktorRemoteCause::Timeout
{
    show("the power board doesn't answer");
}
```

When the server didn't let the call in, `error.refusal` has the reason, like a full server or a client built from an older version.

A `.latest()` stream ends when it loses the server, so just open a new session on the same client. With `.attempts(attempts).latest()` it connects again by itself, also when nothing is on its way, and only gives you the error when it didn't work that many times in a row.

Don't throw the results away when it's a save, that's the only place you hear that the server is gone. The last value also needs your program to stay up, so before you quit drop the sender and read the results until they end.

[Client example](https://github.com/Viterkim/aktor/blob/main/integrations/remote/src/bin/client.rs)

### A client on its own

A binary that only calls doesn't need the bodies, and it doesn't need `serialport` either. Give the shared crate a `server` feature that only the server turns on.

```toml
[features]
server = ["aktor-remote/server", "dep:serialport"]

[dependencies]
aktor-remote = { version = "0.0.20", default-features = false }
serialport = { version = "4", optional = true }
```

Without it `PowerManager` is an empty type with the same name, like on the page of a browser worker. Put `#[aktor(remote)]` above the struct's derives, and on an `impl PowerManager` with your own methods. When you build the client and the server in one `cargo build`, Cargo turns the server on for both.

### Retries

Each call gets one attempt with the timeout in `AktorClientOptions`. Give it more attempts when the operation is safe to repeat. `attempts` is a `NonZeroUsize`, like `max_connections` on the server.

```rust
let target = set_target(&power, 10)
    .attempts(attempts)
    .await
    .er(())?;
```

`attempts` includes the first try and the timeout is per attempt. A slow call can have its own client with a longer timeout. After a timeout or a lost reply the call may have run already or still be running. Your function's own `Err` doesn't trigger a retry.

## Server

Start the socket right after the actor it serves so the socket closes first. The actor you serve needs its own thread, like a `TokioThread`, and the socket is a `TokioTask` or `TokioThread` with `listen` in its `start`.

```rust
#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorMainStarting) -> ErResult<(), BootErr> {
    let power = app.start(power_actor, ()).await;

    let address = AktorListenAddress::Unix {
        path: "/run/power.sock".into(),
        permissions: 0o600,
    };
    let socket = AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Try(async move |power: Aktor<PowerManager>| {
            aktor_remote::listen(address, &power, AktorListenOptions {
                max_frame: aktor_remote::MAX_FRAME,
                max_connections,
                io_timeout: Duration::from_secs(5),
                compress: false,
                on_client_error: |(_, report)| eprintln!("{report}"),
            }).await
        }),
        end: (),
    };
    app.start(socket, &power).await.er("open the socket")?;

    Ok(())
}

let app = aktor_main(AktorMainSetup {
    start: boot,
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
    grace: Duration::from_secs(5),
    process: AktorProcess::Exit,
}).await.er(())?;

app.close_with(tokio::signal::ctrl_c().await).await.er(())?;
```

[Server example](https://github.com/Viterkim/aktor/blob/main/integrations/remote/src/bin/server.rs)

Every connected client queues work on the same actor (or pass a testing `Mock` to the same listener). Client errors go to `on_client_error` with the full report, and it says which client it was. A client whose call crashed the actor, or whose functions don't match the server, gets the full report in its own error too. A broken listening socket closes the app.

## TCP / UDP

Use `AktorAddress::Tcp` on the client and `AktorListenAddress::Tcp` on the server, or `Utp` on both, that's reliable and ordered over UDP. Neither has TLS or a login, so everybody who reaches the port can call every remote function. On the internet, put it behind SSH or WireGuard. On Unix, `permissions` sets the socket and lock file mode. Each side chooses whether to compress what it sends.

The handshake checks the client's remote operations and derived `Pak` layouts automatically. Bump `VERSION` in your `impl Encode` on both sides when you change a handwritten wire format or a type inside it.
