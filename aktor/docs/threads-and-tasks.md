# Threads and tasks

## TLDR

Use an [actor](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md) for something you call functions on. A decoder can just run on a thread.

- [`aktor_blocking`](#aktor_blocking) for one slow function like reading a file (`std_thread` or `tokio`)
- `aktor_thread` for a loop that checks when to stop (`std_thread` or `tokio`)
- `aktor_task` for async code that mostly waits (`tokio`)
- `aktor_thread_async` for heavy async work or a future that isn't `Send` (`tokio`)
- `aktor_task_local` to use JS objects on the current thread (`browser_local`)

Use `browser_threads` for the first four in the browser.

## aktor_blocking

Start the read on its own thread when you open the drawing.

```rust
let mut load = aktor_blocking(&app, "open drawing", AktorAtStop::CantStop, move || fs::read(path));
```

Keep the `AktorAnswer` in your window and check each frame.

```rust
if let Some(result) = load.try_take() {
    show_drawing(result.er(())?);
}
```

After you've taken the result `try_take()` returns `None`. In async code just write `let bytes = load.await.er(())?;`.

`load.stop()` can't interrupt a read in progress. `CantStop` lets you quit halfway through. Use `MustFinish` to wait for a [save](#save).

If you drop `load`, the read keeps running and any error you didn't read ends up in the app's `on_failure`.

## Thread

Pass the app or runner, setup, function and `end` (`AktorToApp` to report failures, [`AktorReturn`](#result) for the result or [your own function](#task)).

Keep the handle in your window so closing the window stops the player. Don't just write `aktor_thread(..);`, with `WhenDropped` that stops it right there!

```rust
use aktor::*;
use std::{fs, io, time::Duration};

let app = aktor_app(AktorAppSetup {
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
    grace: AktorLimit::For(Duration::from_secs(5)), // Shared by all the threads and tasks
    process: AktorProcess::KeepRunning,
});

let (frames, newest) = aktor_slot();
let player = aktor_thread(
    &app,
    AktorThreadSetup {
        name: "player".into(),
        kind: AktorThreadKind::Std,
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    move |stop| play(film, frames, stop),
    AktorToApp,
);

struct Window {
    player: AktorWorkHandle,
    newest: AktorSlotReader<Frame>,
}

let mut window = Window { player, newest };
```

Draw with `window.newest.take()` (`None` if there's nothing new).

If you already have an app from `aktor_main` use that. Drop doesn't close the app! Wait for `app.close_now().await` in `main` or you can exit halfway through a [save](#save). Without async use `aktor_block_on(app.close_now())`.

## Stop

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

A stop wakes a thread waiting on a bell or a [slot](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#slots). Break on `false` from `bell.wait()` or `Stopped` from the slot or you'll spin. `MustFinish` reads the last value first.

`aktor_sleep` wakes up on stop.

```rust
move |_| {
    while aktor_sleep(Duration::from_secs(60)) {
        sync_notes(&server);
    }

    sync_notes(&server);
}
```

If `device.wait()` blocks, tell aktor how to wake it up.

```rust
let _wake = stop.on_stop(move || waker.wake());
device.wait();
```

Dropping the guard before the stop unregisters the callback. Registering after the stop runs it immediately.

Don't use `on_stop` in a blocking browser thread, it panics there.

In async code use your usual sleep. `CanBeCut` skips queued tasks on stop, `MustStart` polls them at least once. Running tasks get one last poll and then aktor drops the future.

If you need time to drain the service use `MustFinish` and stop it yourself within the grace period.

```rust
async move |stop: AktorStopping| {
    tokio::select! {
        result = serve(&service) => result,
        () = stop.stopped() => service.drain().await,
    }
}
```

Wait for `AktorGone::Yes` before opening the same device again.

```rust
match window.player.close_now().await {
    AktorGone::Yes => {}
    AktorGone::StillRunning => show("The graphics driver hangs"),
}
```

Drop a tab's runner and its tasks can pass on `AktorRunnerEnded` with `?` without triggering `on_failure`. The same error from another tab still counts as a failure because nobody asked that task to stop. The [same rule](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#closing-the-app) applies on app quit, `close_now()` and `answer.stop()`.

## stops and if_it_ends

Use `stops: AktorStops::OnlyWithOwner` to keep playing until the app or runner closes. `close_now()` works with either option.

`if_it_ends` says what happens when the work ends by itself (including a crash). Stopping the player yourself won't close the app.

- `OwnerGoesOn` keeps the app or runner going. You get the error in `end` or the answer, or in `on_failure` with `AktorToApp` or an unread answer.
- `OwnerCloses` closes the app or runner with the result of the work. A window thread returning `Ok(())` counts as a normal quit.
- `OwnerFails` treats any exit as a failure (e.g. an HTTP server that should run forever).

## Save

Start the save before `app.close_now()` or in an actor's `end` (you can't start one in `on_close`). `MustFinish` waits for queued saves.

```rust
drop(aktor_blocking(&app, "save drawing", AktorAtStop::MustFinish, move || fs::write(path, drawing)));
```

If your drawing derives `pakke::Pak` ([`pakke = "0.0.4"`](https://github.com/Viterkim/pakke#save-a-file)) you can just pass `move || pakke::save_file(path, &drawing)`. Use [one writer](#a-program-without-async) if you save on every edit.

If you drop the answer, write errors go to `on_failure` while the app is running. During shutdown a failed `MustFinish` ends up in the close report even if the write just passed on a stop with `?`.

[`grace: AktorLimit::Wait`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#whos-still-running) waits indefinitely. `For(duration)` reports a timeout like this.

```text
Shutdown failed, save drawing ran out of time and may not have saved everything
```

## CantStop

Use `CantStop` if a thread can get stuck reading stdin, a pty or a hung network drive. We ask it to stop and run `end` without waiting for the read. Don't save anything on that thread on quit.

```rust
let (mut typed, mut newest) = aktor_slot::<Vec<String>>();

aktor_thread(
    &app,
    AktorThreadSetup {
        name: "stdin".into(),
        kind: AktorThreadKind::Std,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CantStop,
    },
    move |stop| -> io::Result<()> {
        for line in io::stdin().lines() {
            let line = line?;
            if stop.is_stopping() {
                break;
            }

            // send would overwrite the unread lines
            typed.change(|lines| lines.get_or_insert_with(Vec::new).push(line));
        }

        Ok(())
    },
    |went| match went {
        AktorWent::Done(()) | AktorWent::Stopped => {}
        AktorWent::StillRunning(_) => {} // A blocked read is normal for CantStop
        AktorWent::Failed(_, report)
        | AktorWent::NeverRan(report)
        | AktorWent::Crashed(report) => show_error(&report),
    },
);
```

Only start one reader or the old one can eat the next line.

## Task

Call `Handle::current()` inside your Tokio runtime (`aktor_app` doesn't start one).

```rust
use tokio::runtime::Handle;

let chat = aktor_task(
    &app,
    AktorTaskSetup {
        name: "chat".into(),
        kind: AktorTaskKind::Tokio(Handle::current()),
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| read_messages(socket).await,
    |went| match went {
        // Returning Ok after a stop still gives you Done
        AktorWent::Done(()) | AktorWent::Stopped => show("The chat is closed"),
        AktorWent::Failed(ChatErr::Kicked, _) => show("You got kicked"),
        AktorWent::Failed(_, report)
        | AktorWent::NeverRan(report)
        | AktorWent::Crashed(report)
        | AktorWent::StillRunning(report) => show_error(&report),
    },
);
```

## Async thread

Give the decoder its own thread so it doesn't block other tasks. The closure, `end` and result have to be `Send`. Inside the future you can keep an `Rc` across an await.

```rust
aktor_thread_async(
    &app,
    AktorThreadAsyncSetup {
        name: "speakers".into(),
        // Tokio makes a runtime per thread. TokioOn(Handle::current()) shares yours
        kind: AktorThreadAsyncKind::Tokio,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| serve_speakers(sound).await,
    |went| if let Some(report) = went.report() {
        show_error(report);
    },
);
```

## Result

Pass `AktorReturn` for `end` to get an `AktorWork<T, E>` with a handle and an `AktorAnswer<T, E>`. Return `()` or a `Result` directly. Use `AktorDone(film)` for a value when nothing can fail.

```rust
let export = aktor_thread(&app, setup, move |stop| render(project, stop), AktorReturn);

match export.answer.await {
    Ok(film) => upload(film).await,
    Err((AktorWentError::Stopped, _)) => {}
    Err((_, report)) => show_error(&report),
}
```

Keep the handle! With `WhenDropped`, writing `let answer = aktor_thread(..).answer;` stops the thread right there. You can drop `export.handle` to stop it on purpose and still await `export.answer`.

Awaiting the answer gives you `Result<T, (AktorWentError<E>, String)>`. Match `AktorWentError::Failed(error)` for your own error. With `ErResult` you get the top error and the full report. Return `render(project, stop).er_share()` to keep the tree.

In a draw loop use `let mut export` and check `export.answer.try_take()` each frame. `is_finished()` stays true after you've taken the answer.

`AktorWentError::Stopped` means the work was stopped and it's gone. `StillRunning` means aktor gave up waiting, so don't reopen the device yet.

## Wait until it's open

Use `aktor_open` to wait for the sample rate.

```rust
let (thread, rate) = aktor_open(|opened| {
    aktor_thread(&app, setup, move |stop| -> ErResult<(), DeviceErr> {
        let device = open_device().er(())?;
        opened(device.sample_rate());

        play_sound(device, sound, stop).er(())
    }, AktorReturn)
}).await.er(())?;
```

If the thread exits before calling `opened` you get its error. Returning success without calling `opened` gives you `AktorWentError::Crashed`.

Without async use `aktor_block_on(aktor_open(..))`.

## Several that stop together

```rust
let pumps = aktor_empty_runner(&app, AktorOnClose::Return);

for tank in tanks {
    aktor_task(
        &pumps,
        AktorTaskSetup {
            name: format!("pump {}", tank.number),
            kind: AktorTaskKind::Tokio(Handle::current()),
            stops: AktorStops::OnlyWithOwner,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::CanBeCut,
        },
        async move |_| pump(tank).await,
        |went| if let Some(report) = went.report() {
            show_error(report);
        },
    );
}

if let Err((_, report)) = pumps.close_now().await {
    show_error(&report);
}
```

Drop `pumps` to close the runner or use `pumps.stop_current()` if you want to start more tasks later.

`pumps.running()` lists the tasks. `pumps.is_closed()` checks if the runner has finished closing.

## Without an app

In a library you can put a runner right in the encoder.

```rust
pub struct Encoder {
    pictures: AktorSlotWriter<Picture>,
    _own: AktorRunner,
    _driver: Driver,
}
impl Encoder {
    pub fn open(driver: Driver) -> Result<Self, DriverErr> {
        let session = driver.open_session()?;
        let (pictures, mut newest) = aktor_slot();

        let own = aktor_own_runner(AktorOwnRunnerSetup {
            on_close: Box::new(|closed| if let Err((_, report)) = closed { log::error!("{report}") }),
            grace: AktorLimit::Wait,
            at_drop: AktorAtDrop::Wait,
        });

        aktor_thread(
            &own,
            AktorThreadSetup {
                name: "encoder".into(),
                kind: AktorThreadKind::Std,
                stops: AktorStops::OnlyWithOwner,
                if_it_ends: AktorIfItEnds::OwnerCloses,
                at_stop: AktorAtStop::MustFinish,
            },
            move |_| -> Result<(), DriverErr> {
                while let AktorWait::Ready(picture) = newest.wait() {
                    session.encode(picture)?;
                }

                session.finish()
            },
            |_| {}, // OwnerCloses puts errors in on_close
        );

        Ok(Self { pictures, _own: own, _driver: driver })
    }
}
```

Rust drops fields in order so put `_own` above `_driver`. Dropping the driver while the encoder thread is still running can crash the whole program.

`AktorAtDrop::Wait` can block forever here because we chose `AktorLimit::Wait`. Drop the encoder outside its own thread, which can't wait for itself. Use `close_now().await` in async code and in the browser (no `AktorAtDrop::Wait`). Drop it before `process::exit`, which skips destructors.

If you use `OwnerGoesOn` handle the error in `end` (no app for `on_failure`).

## aktor_beside

Start a thread outside the app if you can afford to lose the work on exit.

```rust
aktor_beside("old thumbnails", move || fs::remove_dir_all(folder), |went| {
    if let Some(report) = went.report() {
        log::warn!("{report}");
    }
});
```

You can drop the handle right away. If you use `AktorToApp` or drop the answer unread, errors go to the first open app or stderr.

## Waiting with a limit

Pass `&mut answer` so you can carry on waiting after the timeout.

```rust
let mut answer = aktor_beside("audio devices", list_devices, AktorReturn).answer;

loop {
    match aktor_wait_for(Duration::from_secs(6), &mut answer).await {
        AktorWaited::Ready(result) => break show(result.er(())?),
        AktorWaited::TimedOut => show_reading(),
        AktorWaited::Stopped => break,
    }
}
```

You get `Stopped` when the thread or task you're waiting in is asked to stop.

Without async use `aktor_block_for(duration, &mut answer)` or just `aktor_block_on(answer)` without a limit.

## aktor_after

```rust
let slow = aktor_after(Duration::from_secs(10), || eprintln!("Still waiting for the lock"));
let lock = file.lock()?;
drop(slow);
```

Drop the guard to cancel a pending warning. Once the timer thread picks it up, drop won't cancel it or wait for it.

## A program without async

Use `std_thread` and keep one thread for all your edits or two writes can finish in the wrong order.

```rust
let save = AktorThreadSetup {
    name: "save drawing".into(),
    kind: AktorThreadKind::Std,
    stops: AktorStops::OnlyWithOwner,
    if_it_ends: AktorIfItEnds::OwnerGoesOn,
    at_stop: AktorAtStop::MustFinish,
};

let (mut changed, mut newest) = aktor_slot::<Vec<u8>>();
let write = move |_| {
    let mut saved = Ok(());

    // A ? here would stop all future saves on the first write error.
    while let AktorWait::Ready(drawing) = newest.wait() {
        saved = fs::write(&path, drawing);
    }

    saved
};

aktor_thread(&app, save, write, AktorToApp);
```

On each edit `changed.send(drawing.clone())` replaces the pending drawing. `MustFinish` reads the last one on `aktor_block_on(app.close_now())`.

You can also run an [actor without async](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#without-async).

## Calling an actor

Clone the handle from the [app with several actors](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#multiple-actors). `MustFinish` keeps the database open for the insert on quit.

```rust
let users = app.users.clone();
let insert = async move |_| insert_user(&users, "Katten".into()).await;

aktor_task(&app, setup, insert, AktorToApp);
```

Inside a runner's `start` you can get the plain handle with [`runner.inside(&actor)`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/examples.md#a-task-next-to-an-actor).

## Desktop and browser

```rust
#[cfg(not(target_family = "wasm"))]
const THREAD: AktorThreadKind = AktorThreadKind::Std;
#[cfg(target_family = "wasm")]
const THREAD: AktorThreadKind = AktorThreadKind::Browser;
```

Drawing needs the browser's event loop so use an async thread (pass a window on desktop or a canvas ticket in the browser).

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
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| -> ErResult<(), PaintErr> {
        let mut surface = open_surface(target).await.er(())?;

        while let AktorWait::Ready(frame) = newest.next().await {
            surface.paint(frame);
        }

        Ok(())
    },
    AktorToApp,
);
```

For tasks use `AktorTaskKind::BrowserShared { workers: 4 }`. See [In the browser](https://github.com/Viterkim/aktor/blob/main/aktor/docs/browser.md) for canvas tickets, drawing on each animation frame and build flags.
