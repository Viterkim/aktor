# Threads and tasks

For code that runs beside the rest of your app and that nobody calls, like a player, an export or a chat. Your app stops it, waits for it and tells you how it went.

Something the rest of your app calls, like a database, is an actor. That's in [Examples / Patterns](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md).

## TLDR

- `aktor_thread` for plain code that blocks or takes long, like a decoder
- `aktor_task` for async code that mostly waits, like a chat
- `aktor_thread_async` for async code that takes long or isn't `Send`
- `aktor_task_local` for async code in the browser that can't leave the thread it's on, like a JS object of the page
- `aktor_empty_runner` for several of them that stop together
- `aktor_own_runner` when you have no app to put them in
- `aktor_beside` for something nobody waits for, like cleaning up

The first four take who they belong to, a setup, your body and an `end`. The setup has no defaults, rustc tells you when a field is missing.

`aktor_thread` needs the `std_thread` or the `tokio` feature, the async ones need `tokio`. In the browser that's `browser_threads`, and `browser_local` for `aktor_task_local`.

## Thread

Use the app you got from `aktor_main`. Without actors you can start an empty one with `aktor_app`.

```rust
use aktor::*;
use std::{fs, io, time::Duration};

let app = aktor_app(AktorAppSetup {
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
    // How long the app waits for somebody who hangs.
    grace: Duration::from_secs(5),
    // `Exit` ends the process after `on_close`.
    process: AktorProcess::KeepRunning,
});

let (frames, newest) = aktor_slot();
let player = aktor_thread(
    &app,
    AktorThreadSetup {
        name: "player".into(),
        kind: AktorThreadKind::Std,
        // Dropping `player` stops it, so keep it in its window.
        life: AktorLife::UntilDropped,
        at_stop: AktorAtStop::CanBeCut,
    },
    move |stop| play(film, frames, stop),
    // This is `end`. It runs exactly once, usually on the player's thread.
    |went| if let Some(report) = went.report() {
        eprintln!("{report}");
    },
);

struct Window {
    // It's `AktorWorkHandle<T>` when your `end` returns a `T`.
    player: AktorWorkHandle,
    newest: AktorSlotReader<Frame>,
}

let mut window = Window { player, newest };
```

`play` sends frames through the slot so you can draw on the window thread. In the draw loop `window.newest.take()` gives you the newest one or `None` if there's nothing new.

Dropping `app` doesn't close it. End your `main` with `app.close_now().await`, or with `aktor_block_on(app.close_now())` when it isn't async. The process can exit in the middle of a [save](#save) without it.

## Stop

Look at `stop` in a loop that never waits.

```rust
fn play(film: Film, mut frames: AktorSlotWriter<Frame>, stop: AktorStopping) {
    for frame in film {
        if stop.is_stopping() {
            return;
        }

        frames.send(frame);
    }
}
```

Sleep with `aktor_block_for`. A stop wakes that up, and it can't wake up a `thread::sleep`:

```rust
move |stop: AktorStopping| {
    // `TimedOut` is a minute later, everything else is a stop.
    while aktor_block_for(Duration::from_secs(60), stop.stopped()) == AktorWaited::TimedOut {
        sync_notes(&server);
    }

    // What changed in the last minute
    sync_notes(&server);
}
```

A browser thread doesn't have that one, there it's `AktorBell::new().wait_for(duration) == AktorRang::TimedOut`.

A stop wakes a wait on a bell or a [slot](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#slots) too. End the loop when you get `Stopped` or it spins. With `MustFinish` you still get what's in the slot first, so the last thing somebody sent gets saved too.

Wake a device that blocks with `on_stop` (on desktop, a browser thread that blocks can't run it):

```rust
// Keep the guard as long as the device can block.
let _wake = stop.on_stop(move || waker.wake());
device.wait();
```

Async code with `CanBeCut` doesn't have to look, it's dropped at its next `.await`. With `MustFinish` it does:

```rust
async move |stop: AktorStopping| {
    tokio::select! {
        result = serve(&service) => result,
        // Finish what you have, until the `grace` is over
        () = stop.stopped() => service.drain().await,
    }
}
```

Dropping the handle only stops a thread with `UntilDropped`. Use `close_now()` to stop any of them and wait until you can open the same device again.

```rust
match window.player.close_now().await {
    AktorGone::Yes => {}
    // The grace is over and it still hangs, you can't kill a thread.
    AktorGone::StillRunning => show("The graphics driver hangs"),
}
```

## Life

`life` says who stops it and what happens to its app or runner when it's over, crashed or not.

- `UntilDropped` for something with an owner, like the player of a window. Never throw this handle away, `aktor_thread(..);` on its own line stops it right there
- `UntilDone` for a save, an export or anything else you start and forget
- `EndsOwner` for the one thing a runner is there for, like an import. The runner closes when it's over
- `OwnerNeedsIt` for something that must never end by itself, like the HTTP of a server. When it does, that's a failure and its app or runner closes

## Save

Start the save when the window closes, before you call `app.close_now()`. With `MustFinish` the app waits even if the thread hasn't started yet. You can still start one in an actor's `end`. By `on_close` it's too late.

```rust
let save = AktorThreadSetup {
    name: "save drawing".into(),
    kind: AktorThreadKind::Std,
    life: AktorLife::UntilDone,
    at_stop: AktorAtStop::MustFinish,
};

aktor_thread(&app, save, move |_| fs::write(path, drawing), |went| went);
```

With [`pakke = "0.0.3"`](https://github.com/Viterkim/pakke#save-a-file) and `#[derive(pakke::Pak)]` on your drawing you can use `move |_| pakke::save_file(path, &drawing)`. Keep [one writer](#a-program-without-async) when you save on every edit.

With `|went| went` a failed write goes to `on_failure` while the app is open. Once it's closing the error goes in the close report.

Take a `grace` your slowest save fits in. One that isn't done by then is the first line of the report.

```text
Shutdown failed, save drawing ran out of time and may not have saved everything
```

## A thread nobody can wake

For stdin, a pty or a network drive that hangs. A read on those comes back when it wants to, so say `CantStop` and nobody waits for it. The app can be gone right after the stop, so don't save anything in there after it:

```rust
let (mut typed, mut newest) = aktor_slot::<Vec<String>>();

aktor_thread(
    &app,
    AktorThreadSetup {
        name: "stdin".into(),
        kind: AktorThreadKind::Std,
        life: AktorLife::UntilDone,
        at_stop: AktorAtStop::CantStop,
    },
    move |stop| -> io::Result<()> {
        for line in io::stdin().lines() {
            let line = line?;
            if stop.is_stopping() {
                break;
            }

            // `change` keeps the lines nobody took yet
            typed.change(|lines| lines.get_or_insert_with(Vec::new).push(line));
        }

        Ok(())
    },
    |went| match went {
        AktorWent::Done(()) | AktorWent::Stopped => {}
        // It's still in the read while the app closes. That's how it goes here, and no failure.
        AktorWent::StillRunning(_) => {}
        AktorWent::Failed(_, report)
        | AktorWent::NeverRan(report)
        | AktorWent::Crashed(report) => show_error(&report),
    },
);
```

Start this once for the whole program. An old one is still in its read, so it eats the next line of a second one.

## Task

Call `Handle::current()` inside your tokio runtime. `aktor_app` doesn't start one.

```rust
use tokio::runtime::Handle;

let chat = aktor_task(
    &app,
    AktorTaskSetup {
        name: "chat".into(),
        kind: AktorTaskKind::Tokio(Handle::current()),
        life: AktorLife::UntilDropped,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| read_messages(socket).await,
    |went| match went {
        // `Done` when it returned, also after a stop. `Stopped` when it never got to that.
        AktorWent::Done(()) | AktorWent::Stopped => show("The chat is closed"),
        // Your own error to match on, and the whole report next to it.
        AktorWent::Failed(ChatErr::Kicked, _) => show("You got kicked"),
        AktorWent::Failed(_, report)
        | AktorWent::NeverRan(report)
        | AktorWent::Crashed(report)
        | AktorWent::StillRunning(report) => show_error(&report),
    },
);
```

Don't decode or count for long in a task, everybody else on its thread waits. Use `aktor_thread_async` for that.

## Async thread

What you move to the thread has to be `Send`. What you make in there can stay there, like an `Rc`.

```rust
aktor_thread_async(
    &app,
    AktorThreadAsyncSetup {
        name: "speakers".into(),
        // A runtime of its own. `TokioOn(Handle::current())` uses yours, that's cheaper with dozens of them.
        kind: AktorThreadAsyncKind::Tokio,
        life: AktorLife::UntilDone,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| serve_speakers(sound).await,
    |went| if let Some(report) = went.report() {
        show_error(report);
    },
);
```

## Result

A body returns nothing or a `Result`. When nothing in it can fail return `AktorDone(film)` for a value, and then there's no `Failed` to match.

`result()` gives you whatever your `end` returned. With `|went| went` that's all of it, like `AktorWent::Done(film)`. When you only want a `?`, use `into_result()`.

```rust
let export = aktor_thread(&app, setup, move |stop| render(project, stop), |went| went);

// `None` when it was stopped
if let Some(film) = export.result().await.into_result().er(())? {
    upload(film).await;
}
```

There's only one result, so asking twice panics unless you dropped the first wait before it was done, like after a timeout.

With `|went| went` or `|went| went.into_result()` the app's `on_failure` hears what failed when nobody asks. Every other `end` keeps it for itself, so don't write `|_| {}` for something that can fail.

## Wait until it's open

For a thread that opens a device, when you want to return the error if it can't. Open it in the body and say so with a oneshot:

```rust
async fn open_speakers(
    app: &impl AktorOwner,
    setup: AktorThreadSetup,
    sound: Sound,
) -> ErResult<Speakers, SpeakersErr> {
    let (opened, is_open) = tokio::sync::oneshot::channel();
    let thread = aktor_thread(app, setup, move |stop| -> ErResult<(), DeviceErr> {
        let device = open_device().er(())?;
        let _ = opened.send(());

        play_sound(device, sound, stop).er(())
    }, |went| went);

    // It got no thread, returned an error, panicked or was stopped. `opened` is dropped then, so you hear it at once.
    if is_open.await.is_err() {
        thread.result().await.into_result().er(())?;
        // No error, so the app closed before it was open.
        er_bail!(());
    }

    Ok(Speakers { thread })
}

struct Speakers {
    // When it breaks later and nobody asks for the `result()`, `on_failure` hears it.
    thread: AktorWorkHandle<AktorWent<(), DeviceErr>>,
}
```

In plain code use a `std::sync::mpsc::channel()` and `aktor_block_on(thread.result())`.

A browser worker that [crashes as a whole](https://github.com/Viterkim/aktor/blob/main/aktor/docs/browser.md#crashes) drops nothing, so there wait for `thread.wait_until_closed()` in the same `select!`.

`end` runs inside of `aktor_thread` when there's no thread, so don't hold a lock that it takes.

## Several that stop together

Give them a runner where they'd have the app:

```rust
let pumps = aktor_empty_runner(&app, AktorEmptyRunnerSetup {
    // The app's `on_failure` hears it unless you wait for the report yourself.
    on_close: AktorOnClose::ToApp,
    grace: AktorGrace::LikeApp,
});

for tank in tanks {
    aktor_task(
        &pumps,
        AktorTaskSetup {
            name: format!("pump {}", tank.number),
            kind: AktorTaskKind::Tokio(Handle::current()),
            // When one fails the other pumps go on
            life: AktorLife::UntilDone,
            at_stop: AktorAtStop::CanBeCut,
        },
        async move |_| pump(tank).await,
        |went| if let Some(report) = went.report() {
            show_error(report);
        },
    );
}

// All of them hear it at once and everything else in the app goes on.
if let Err((_, report)) = pumps.close_now().await {
    show_error(&report);
}
```

Keep `pumps`, it's an `AktorRunner<()>` and dropping it stops them too. `pumps.is_closed()` says if it ended by itself.

A closed runner stays closed. Make a new one to start them again.

## Without an app

For a struct that has a thread and doesn't know what app it's in. `aktor_own_runner` is a runner of its own, and dropping it closes it:

```rust
pub struct Encoder {
    pictures: AktorSlotWriter<Picture>,
    // Fields drop from top to bottom. Its thread still uses the driver, so this goes before that.
    _own: AktorRunner,
    _driver: Driver,
}
impl Encoder {
    pub fn open(driver: Driver) -> Result<Self, DriverErr> {
        let session = driver.open_session()?;
        let (pictures, mut newest) = aktor_slot();

        let own = aktor_own_runner(AktorOwnRunnerSetup {
            on_close: Box::new(|closed| if let Err((_, report)) = closed { log::error!("{report}") }),
            grace: Duration::MAX,
            at_drop: AktorAtDrop::Wait,
        });
        aktor_thread(
            &own,
            AktorThreadSetup {
                name: "encoder".into(),
                kind: AktorThreadKind::Std,
                life: AktorLife::EndsOwner,
                at_stop: AktorAtStop::MustFinish,
            },
            move |_| -> Result<(), DriverErr> {
                while let AktorWait::Ready(picture) = newest.wait() {
                    session.encode(picture)?;
                }

                session.finish()
            },
            |_| {},
        );

        Ok(Self { pictures, _own: own, _driver: driver })
    }
}
```

There's no `on_failure` here. With `EndsOwner` everything that breaks is in `on_close`, with `UntilDone` your `end` has to say it.

Closing the driver under a thread that still hangs in there takes the whole program down. So we use `AktorAtDrop::Wait` with `Duration::MAX`. Dropping it can block forever, don't do that in async code.

`process::exit` drops nothing, so drop it yourself before that.

In the browser there's no `Wait`, a page can't stand still. Use `close_now().await` there.

## Something nobody waits for

```rust
aktor_beside("old thumbnails", move || fs::remove_dir_all(folder), |went| {
    if let Some(report) = went.report() {
        log::warn!("{report}");
    }
});
```

When the program ends in the middle of it, it's gone and you don't hear about it. What has to get done goes in an app or an own runner.

## Waiting with a limit

`aktor_block_on` waits in plain code for anything you'd `.await`, like a call to an actor or the `result()` of a thread. This is the same with a limit:

```rust
// Its `end` returns the programs, or nothing when it failed.
match aktor_block_for(Duration::from_secs(6), reads_programs.result()) {
    AktorWaited::Ready(programs) => show(programs),
    AktorWaited::TimedOut | AktorWaited::Stopped => show_nothing(),
}
```

`Stopped` means somebody stopped the thread calling `aktor_block_for`. With `MustFinish` it goes on waiting up to the limit or the end of the `grace`.

## Say something when it takes long

```rust
let slow = aktor_after(Duration::from_secs(10), || eprintln!("Still waiting for the lock"));
let lock = file.lock()?;
drop(slow);
```

## A program without async

Turn on the `std_thread` feature and you never see an `await` or a runtime. Two writes to the same file can finish in the wrong order, so use the [same setup](#save) and start one thread for all the edits.

```rust
let (mut changed, mut newest) = aktor_slot::<Vec<u8>>();
let write = move |_| {
    let mut saved = Ok(());

    // With a `?` in here one full disk ends it, and nothing after that gets saved
    while let AktorWait::Ready(drawing) = newest.wait() {
        saved = fs::write(&path, drawing);
    }

    saved
};

aktor_thread(&app, save, write, |went| went);
```

On each edit, `changed.send(drawing.clone())` replaces what the thread hasn't picked up yet. With `MustFinish` it still takes the last one when you call `aktor_block_on(app.close_now())`.

For something you call, like a database, there's an [actor without async](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#without-async).

## Calling an actor

Move a clone of the handle into the body. With `MustFinish` the database stays open for the save while the app closes. Here's the [app with several actors](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#multiple-actors).

```rust
let users = app.users.clone();
let insert = async move |_| insert_user(&users, "Katten".into()).await;

aktor_task(&app, setup, insert, |went| went);
```

In the `start` of a runner take the handle from `inside`, that's in [Runners](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#a-task-next-to-an-actor).

## Desktop and browser

A thread that only counts, like a decoder, needs another `kind` and nothing else:

```rust
#[cfg(not(target_family = "wasm"))]
const THREAD: AktorThreadKind = AktorThreadKind::Std;
#[cfg(target_family = "wasm")]
const THREAD: AktorThreadKind = AktorThreadKind::Browser;
```

Drawing has to be async there, a browser thread that blocks never gets to show its picture. This loop runs on both:

```rust
#[cfg(not(target_family = "wasm"))]
const PAINTER: AktorThreadAsyncKind = AktorThreadAsyncKind::Tokio;
#[cfg(target_family = "wasm")]
const PAINTER: AktorThreadAsyncKind = AktorThreadAsyncKind::Browser;

let painter = aktor_thread_async(
    &app,
    AktorThreadAsyncSetup {
        name: "painter".into(),
        kind: PAINTER,
        life: AktorLife::UntilDropped,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| -> ErResult<(), PaintErr> {
        // Yours, with a cfg in it. On desktop it takes the window and in the browser the ticket of a canvas.
        let mut surface = open_surface(target).await.er(())?;

        // `newest` is the reader of an `aktor_slot`.
        while let AktorWait::Ready(frame) = newest.next().await {
            surface.paint(frame);
        }

        Ok(())
    },
    |went| went,
);
```

Tasks are `AktorTaskKind::BrowserShared { workers: 4 }` there. The ticket, drawing exactly with the screen and how to build it are in [In the browser](https://github.com/Viterkim/aktor/blob/main/aktor/docs/browser.md).
