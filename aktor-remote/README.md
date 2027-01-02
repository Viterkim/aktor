# Aktor remote

Call functions on an actor in another process over a Unix socket, TCP or UDP/uTP with Tokio.

```toml
[dependencies]
aktor = { version = "0.0.21", features = ["tokio"] }
aktor-remote = "0.0.21"
```

## Shared functions

Share the actor and functions in a crate. Put `#[aktor(remote)]` above the state's derives and on each remote function. Plain `#[aktor]` stays local.

```rust,ignore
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

Derive `Pak` on arguments and replies. The handshake checks shapes for every function the client knows. A handwritten `impl Encode` hides the format, so bump `VERSION` on both ends when it changes (including the types inside yours).

## Client

`AktorClient::new` checks your options and the first call opens the connection.

```rust,ignore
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

`set_target(&power, 10).await` returns `Result<i32, (AktorDeliveryError, String)>`. If your query returns a `Result<T, E>`, you get that whole result inside `Ok`.

```rust,ignore
if let Err((error, _)) = set_target(&power, 10).await
    && error.cause == AktorRemoteCause::Timeout
{
    show("the power board doesn't answer");
}
```

`error.refusal` tells you if the server is full (`ConnectionLimit`) or a function didn't match (`UnsupportedOperation`).

[Client example](https://github.com/Viterkim/aktor/blob/main/integrations/remote/src/bin/client.rs)

### A client on its own

To skip `serialport` on the client turn off the default features of `aktor-remote` and give the shared crate a `server` feature.

```toml
[features]
server = ["aktor-remote/server", "dep:serialport"]

[dependencies]
aktor-remote = { version = "0.0.21", default-features = false }
serialport = { version = "4", optional = true }
```

Build separately or Cargo enables `server` for both. The client compiles an empty `PowerManager`. Put `#[aktor(remote)]` on `impl PowerManager` to skip its methods.

### Retries

Only retry calls you can run twice! The first one might be running when you time out. `attempts` is a `NonZeroUsize` including the first try (default 1).

```rust,ignore
let target = set_target(&power, 10)
    .attempts(attempts)
    .await
    .er(())?;
```

`timeout` is per attempt (connection, queue and reply). Use a client with a longer timeout for slow calls. We don't retry your function's own `Err`.

You only get `NeverRan` if none of the attempts could have run. If one reply was lost and the retry was refused, `error.outcome` stays `MayHaveRun`.

### Latest

Each `send` replaces any pending input and discards the unread reply.

```rust,ignore
let (slider, mut results) = set_target(&power, 10).latest();
slider.send(20);
slider.send(30);

drop(slider);
while let Some(result) = results.next().await {
    let target = result.er(())?;
    show_target(target);
}
```

If you're saving, drop all senders and read `results` to `None` so you see delivery errors from the last save.

After the session ends `slider.send(..)` does nothing. Start another session on the same client or use `.attempts(attempts).latest()` to reconnect even when idle. The limit counts consecutive failures.

## Server

Start the actor (`TokioThread` or `StdThread` with `std_thread`) then call `listen` in the `start` of a `TokioTask` or `TokioThread`. That way the socket closes first and the actor can finish queued calls.

```rust,ignore
#[derive(Er)]
struct ServeErr(&'static str);
async fn serve(app: &AktorApp, max_connections: NonZeroUsize) -> ErResult<(), ServeErr> {
    let power = aktor_start(app, power_actor()).await.er("start power")?;

    let address = AktorListenAddress::Unix {
        path: "/run/power.sock".into(),
        permissions: 0o600,
    };
    let socket = AktorNew {
        name: "power socket".into(),
        kind: AktorKind::TokioTask {
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Try(async move || {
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
    aktor_start(app, socket).await.er("open the socket")?;

    tokio::signal::ctrl_c().await.er("wait for ctrl c")
}

let app = aktor_app(AktorAppSetup {
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
    grace: AktorLimit::For(Duration::from_secs(5)),
    process: AktorProcess::Exit,
});

aktor_run(app, async |app| serve(app, max_connections).await).await.er(())?;
```

[Server example](https://github.com/Viterkim/aktor/blob/main/integrations/remote/src/bin/server.rs)

All clients queue calls on the same actor (or a testing `Mock`). Idle connections count towards `max_connections` (`NonZeroUsize`) so use `max_idle: 0` on the client to disconnect between calls.

`on_client_error` gives you the report and the client if we know who sent it. Actor crashes and function mismatches are sent back to the client when the report fits in `max_frame`, and you can match a crash on both sides by `error.failure_id`.

A broken listening socket closes the app. On Unix `permissions` sets the mode of the socket and its lock file.

## TCP / UDP

Use `AktorAddress::Tcp` on the client and `AktorListenAddress::Tcp` on the server or `Utp` on both for reliable ordered delivery over UDP. Each end can compress what it sends.

Anyone who can reach the port can call every remote function on the actor. There's no TLS or login so use SSH or WireGuard for access over the internet.
