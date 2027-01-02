# Reference

The [README](https://github.com/Viterkim/aktor#readme) walks through a preview and an Export button. Run the [notes and player example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/tiny.rs) with `cargo run -p aktor --features tokio --example tiny`.

The examples use `use aktor::*;`. On desktop either `std_thread` or `tokio` gives you tasks and threads. In the [browser](https://github.com/Viterkim/aktor/blob/main/aktor/docs/browser.md) use `browser_local` for tasks on the page or `browser_threads` for Web Workers.

## Which one

- [`aktor_task`](#aktor_task) to make a thumbnail or download a file
- [`aktor_thread`](#aktor_thread) for a blocking loop like a decoder
- [`aktor_blocking`](#aktor_blocking) for one blocking call like reading a file
- [`#[aktor]`](#calling-your-functions) for functions you call on a database, a lobby or a device

They belong to the [app](#the-app) or a [runner](#runners). To hand over the newest value between any of them use [`aktor_latest`](#aktor_latest).

## The app

```rust,ignore
use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[tokio::main]
async fn main() -> ErMain {
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|closed| if let Err((_, report)) = closed { eprintln!("{report}") }),
        // 5 seconds for the whole shutdown
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::Exit,
    });

    aktor_run(app, run).await.er(())?;
    Ok(())
}

#[derive(Er)]
struct RunErr;
async fn run(app: &AktorApp) -> ErResult<(), RunErr> {
    let users = AktorNew {
        name: "users".into(),
        kind: AktorKind::TokioThread,
        // `Ready(async || state)` when it can't fail
        start: AktorStart::Try(open_users),
        // Use () if there's nothing to clean up
        end: |db: Connection| db.execute_batch("PRAGMA optimize"),
    };
    let users = aktor_start(app, users).await.er(())?;

    insert_user(&users, "Katten".into()).await.er(())?;
    Ok(())
}

async fn open_users() -> rusqlite::Result<Connection> {
    let db = Connection::open("users.db")?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS user(name TEXT)")?;

    Ok(db)
}
```

You can create the app with `aktor_app` before you start an async runtime.

`aktor_run` closes the app when `run` returns and waits for it, so the database gets its `end` after a `?` too. If the database crashes in the middle of a query, aktor drops `run` and `on_close` gets the report. For more arguments pass `async |app| run(app, config).await`.

### Several actors

Start the database first so the archive can still use it in `end`. They close in reverse order of the `aktor_start` calls.

```rust,ignore
struct Actors {
    users: Aktor<Connection>,
    archive: Aktor<Archive>,
}

#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorApp) -> ErResult<Actors, BootErr> {
    let users = aktor_start(app, users_actor()).await.er("open the users")?;
    migrate(&users).await.er("migrate")?;

    let archive = aktor_start(app, archive_actor(users.clone())).await.er("open the archive")?;

    Ok(Actors { users, archive })
}
```

Startup begins when you call `aktor_start`. On failure you get the error after cleanup. Dropping the future stops that actor and sends any error to `on_failure`.

The app stays open either way. If the archive fails to start and you want to close the database too, pass the error out of `run` with `boot(app).await.er(())?`.

Once an app actor is up, a crash closes the app.

### In a function

```rust,ignore
fn cache_actor() -> impl AktorDefinition<Aktor<Cache>> { .. }

fn users_actor() -> impl AktorTryDefinition<Aktor<Connection>, rusqlite::Error> { .. }
```

An actor that needs another one gets its handle moved in.

```rust,ignore
fn archive_actor(users: Aktor<Connection>) -> impl AktorDefinition<Aktor<Archive>> {
    AktorNew {
        name: "archive".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async move || open_archive(users).await),
        end: (),
    }
}
```

### Queue size and hooks

```rust,ignore
let users = AktorNew { .. }
    .capacity(128) // Defaults to 64
    .hooks(AktorHooks {
        intervals: vec![AktorInterval::new(Duration::from_secs(3600), optimize)],
        after_each: Some(Box::new(|_, operation| println!("{} is done", operation.name))),
        ..AktorHooks::NONE
    });
```

`optimize` is an `async fn` taking `&mut Connection`. For `turn` see [Saving](#saving).

### Without async

Enable `std_thread` and change the database kind in `run` to `AktorKind::StdThread`. You can then drive `run` from a synchronous `main`.

```rust,ignore
let quitting = app.clone();
ctrlc::set_handler(move || drop(quitting.close_now())).er(())?;

aktor_block_on(aktor_run(app, run)).er(())?;
```

Don't use `aktor_block_on` in async code! If you manage shutdown yourself, pass your result to [`close_with`](#closing-the-app). A `?` before that can skip the close.

## Runners

Give each connection its own runner so a crash only takes down that connection. Pass the runner by value to `aktor_start` and you get it back with the actor inside.

```rust,ignore
let runner = aktor_runner(AktorRunnerSetup::InApp { app: &app, on_close: AktorOnClose::ToApp });
let connection = aktor_start(runner, connection_actor()).await.er(())?;

// Err(AktorRunnerEnded) ends the loop. The inner Result is from read_message.
while let Ok(message) = read_message(&connection).await {
    show(message.er(())?);
}
```

Use `.await??` (or `.await.er_flat().er(())?` with er) to return on either error.

Drop `connection` to close the runner (same time limit as the app). To wait for cleanup use `connection.close_now().await`.

- `AktorOnClose::ToApp` sends failures to the app's `on_failure`.
- `Return` lets you take the report with `closed().await` or `close_now().await`. If you drop the runner and all pending waits without reading it, failures go to `on_failure`.
- `Tell(Box::new(|closed| ..))` calls your function with the report.

### In a struct

```rust,ignore
struct Client {
    connection: AktorRunnerOf<Connection>,
    lobby: AktorRunner<AktorInRunner<AktorOnTask<Lobby>>>,
}
```

Share the runner with `Arc`. Cloning the inner handle won't keep the runner alive.

### Several in one runner

Hand the runner to `aktor_start_all` with a function that starts everything. You get the runner back with what the function returned.

```rust,ignore
struct Server {
    database: AktorInRunner<Aktor<Connection>>,
    lobby: AktorInRunner<Aktor<Lobby>>,
}

async fn boot(runner: &AktorRunner) -> ErResult<Server, ServerErr> {
    let database = aktor_start(runner, database_actor()).await.er(())?;
    let lobby = aktor_start(runner, lobby_actor(runner.inside(&database))).await.er(())?;

    Ok(Server { database, lobby })
}

let runner = aktor_runner(AktorRunnerSetup::InApp { app: &app, on_close: AktorOnClose::ToApp });
let server: AktorRunner<Server> = aktor_start_all(runner, boot).await.er(())?;

join(&server.lobby, name).await.er(())?;
```

If the lobby can't start, aktor closes the database and waits for its `end` up to the shutdown deadline. Check the report before retrying. It includes cleanup errors and timeouts, even with `ToApp`. Dropping the future asks this runner to close without waiting.

Dropping `server` stops both and so does a crash in either one. The handles inside won't keep the runner alive.

`runner.inside(&database)` gives you a plain `Aktor<Connection>` for the runner's own actors, threads and tasks. Don't let it out of the runner! Calling it when the runner's closed panics.

```rust,ignore
let database = server.inside(&server.database);
aktor_task(&server, http_setup, async move |stop| serve_http(database, stop).await, |_| {});
```

Set `http_setup.stops` to `OnlyWithOwner` so dropping the handle here leaves the task running. Use `MustFinish` to serve the last requests and `OwnerFails` if the server should never exit by itself.

### Threads and tasks that stop together

```rust,ignore
let pumps = aktor_runner(AktorRunnerSetup::InApp { app: &app, on_close: AktorOnClose::Return });

for tank in tanks {
    aktor_task(
        &pumps,
        format!("pump {}", tank.number),
        move |_| pump(tank),
        |went| if let Some(report) = went.report() {
            show_error(report);
        },
    );
}

stop_button.pressed().await;

if let Err((_, report)) = pumps.close_now().await {
    show_error(&report);
}
```

To stop the current tasks and keep the runner open for more, use `pumps.stop_current()` in place of `close_now()`. Check `pumps.running()` for unfinished work.

### Without an app

In a library you can put a runner right in the encoder.

```rust,ignore
pub struct Encoder {
    pictures: AktorLatestWriter<Picture>,
    _own: AktorRunner,
    _driver: Driver,
}
impl Encoder {
    pub fn open(driver: Driver) -> Result<Self, DriverErr> {
        let mut session = driver.open_session()?;
        let (pictures, mut newest) = aktor_latest();

        let own = aktor_runner(AktorRunnerSetup::Alone {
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

## aktor_blocking

Start the read on a worker when you open the drawing.

```rust,ignore
let mut load = aktor_blocking(&app, "open drawing", AktorAtStop::CantStop, move || fs::read(path));
```

Keep the `AktorAnswer` in your window and check each frame.

```rust,ignore
if let Some(result) = load.try_take() {
    show_drawing(result.er(())?);
}
```

After you've taken the result `try_take()` returns `None`. In async code just write `let bytes = load.await.er(())?;`.

`load.stop()` can't interrupt a read in progress. `CantStop` lets you quit halfway through. Use `MustFinish` to wait for a [save](#save). Blocking calls with `MustFinish` or `MustStart` get their own thread so even a full queue can't hold them up.

If you drop `load`, the read keeps running and any error you didn't read ends up in the app's `on_failure`.

### Keep the sort keys

Aktor reuses workers. If you sort a file list on every edit and want to reuse the space in `keys` too, put the keys in an actor.

```rust
use aktor::aktor;
use std::sync::Arc;

struct FileInfo {
    size: u64,
}

struct Sorter {
    keys: Vec<(u64, usize)>,
}

#[aktor]
fn by_size(sorter: &mut Sorter, files: Arc<Vec<FileInfo>>) -> Vec<usize> {
    sorter.keys.clear();
    sorter.keys.extend(files.iter().enumerate().map(|(index, file)| (file.size, index)));
    sorter.keys.sort_unstable();

    sorter.keys.iter().map(|&(_, index)| index).collect()
}
```

Give the file browser its own runner so closing it stops the sorter.

```rust,ignore
let sorter = AktorNew {
    name: "sorter".into(),
    kind: AktorKind::StdThread, // BrowserThread in the browser
    start: AktorStart::Ready(async || Sorter { keys: Vec::new() }),
    end: (),
};

let runner = aktor_runner(AktorRunnerSetup::InApp { app: &app, on_close: AktorOnClose::ToApp });
let sorter = aktor_start(runner, sorter).await.er(())?;

let (lists, mut sorted) = by_size::latest(&sorter);
on_files_changed(move |files| lists.send(files));

while let Some(Ok(indices)) = sorted.next().await {
    show_order(indices);
}
```

A new list replaces the one waiting to be sorted. A sort already running finishes, but you won't get its stale indices. If `by_size` panics, the runner closes and `Some(Err(AktorRunnerEnded))` ends the loop.

You can also use the thread without touching `Sorter`. For example, before the loop you could start a thumbnail with `.spawn()`. A panic in `shrink` comes back in the [answer](#result) and the sorter keeps running.

```rust,ignore
let thumbnail = sorter.spawn(async move { AktorDone(shrink(picture)) }, AktorAtStop::CanBeCut);
let image = thumbnail.await.er(())?;
```

The sort and `shrink` block each other. Dropping the runner requests a stop, but it can't interrupt either function. Shutdown waits up to the deadline. Use `aktor_blocking` with `CantStop` for reads you can leave behind.

## aktor_thread

Pass the app or runner, setup, function and `end` (`AktorToApp` to report failures, [`AktorReturn`](#result) for the result or [your own function](#aktor_task)).

Keep the handle in your window so closing the window stops the player. Don't just write `aktor_thread(..);`, with `WhenDropped` that stops it right there!

```rust,ignore
let (frames, newest) = aktor_latest();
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
    newest: AktorLatestReader<Frame>,
}

let mut window = Window { player, newest };
```

Draw with `window.newest.take()` (`None` if there's nothing new).

Let `aktor_run` wait for the threads in `main` or you can exit halfway through a [save](#save). Without async use `aktor_block_on(aktor_run(app, run))`.

### Stop

```rust,ignore
fn play(film: Film, mut frames: AktorLatestWriter<Frame>, stop: AktorStopping) {
    for frame in film {
        if stop.is_stopping() {
            return;
        }

        frames.send(frame);
    }
}
```

A stop wakes a thread waiting on a bell or [`aktor_latest`](#aktor_latest). Break on `false` from `bell.wait()` or `Stopped` from `aktor_latest` or you'll spin. With `MustFinish`, `newest.wait()` returns any unread value before `Stopped`.

`aktor_sleep` wakes up on stop.

```rust,ignore
move |_| {
    while aktor_sleep(Duration::from_secs(60)) {
        sync_notes(&server);
    }

    sync_notes(&server);
}
```

If `device.wait()` blocks, tell aktor how to wake it up.

```rust,ignore
let _wake = stop.on_stop(move || waker.wake());
device.wait();
```

Dropping the guard before the stop unregisters the callback. Registering after the stop runs it immediately.

On a browser worker, `on_stop` panics in `aktor_thread` and in regular functions passed to `aktor_task`. A blocked worker can't run the callback. Bells and `aktor_latest` already wake on stop.

In async code `aktor_delay(duration).await` returns only when the time is up. To wake on stop too, use `aktor_wait_for(duration, stop.stopped()).await`.

`CanBeCut` skips queued tasks on stop, `MustStart` polls them at least once. Running tasks get one last poll and then aktor drops the future.

If you need time to drain the service use `MustFinish` and stop it yourself within the grace period.

```rust,ignore
async move |stop: AktorStopping| {
    tokio::select! {
        result = serve(&service) => result,
        () = stop.stopped() => service.drain().await,
    }
}
```

Wait for `AktorGone::Yes` before opening the same device again.

```rust,ignore
match window.player.close_now().await {
    AktorGone::Yes => {}
    AktorGone::StillRunning => show("The graphics driver hangs"),
}
```

Drop a tab's runner and its tasks can pass on `AktorRunnerEnded` with `?` without triggering `on_failure`. The same error from another tab still counts as a failure because nobody asked that task to stop. The [same rule](#closing-the-app) applies on app quit, `close_now()` and `answer.stop()`.

### stops and if_it_ends

Use `stops: AktorStops::OnlyWithOwner` to keep playing until the app or runner closes. `close_now()` works with either option.

`if_it_ends` says what happens when the work ends by itself (including a crash). Stopping the player yourself won't close the app.

- `OwnerGoesOn` keeps the app or runner going. You get the error in `end` or the answer, or in `on_failure` with `AktorToApp` or an unread answer.
- `OwnerCloses` closes the app or runner with the result of the work. A window thread returning `Ok(())` counts as a normal quit.
- `OwnerFails` treats any exit as a failure (e.g. an HTTP server that should run forever).

### Save

Start the save before `app.close_now()` or in an actor's `end` (you can't start one in `on_close`). `MustFinish` waits for queued saves.

```rust,ignore
drop(aktor_blocking(&app, "save drawing", AktorAtStop::MustFinish, move || fs::write(path, drawing)));
```

If your drawing derives `pakke::Pak` ([`pakke = "0.0.4"`](https://github.com/Viterkim/pakke#save-a-file)) you can just pass `move || pakke::save_file(path, &drawing)`. Use [one writer](#a-program-without-async) if you save on every edit.

If you drop the answer, write errors go to `on_failure` while the app is running. During shutdown the close report includes any failed `MustFinish` save, even if `?` just returned a stop error like `AktorRunnerEnded`.

[`grace: AktorLimit::Wait`](#whos-still-running) waits indefinitely. `For(duration)` reports a timeout like this.

```text
Shutdown failed, save drawing ran out of time and may not have saved everything
```

### CantStop

Use `CantStop` if a thread can get stuck reading stdin, a pty or a hung network drive. We ask it to stop and run `end` without waiting for the read. Don't save anything on that thread on quit.

```rust,ignore
let (mut typed, mut newest) = aktor_latest::<Vec<String>>();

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

## aktor_task

Start making the thumbnail and reading the inbox before you await either answer.

```rust,ignore
let preview = aktor_task(&app, "thumbnail", move |_| thumbnail(photo), AktorReturn).answer;
let messages = aktor_task(&app, "inbox", async move |_| read_inbox().await, AktorReturn).answer;
```

Dropping the handle leaves the task running. Closing the app can cut it short. To stop reading when you drop `chat`, use `WhenDropped`.

```rust,ignore
let chat = aktor_task(
    &app,
    AktorTaskSetup {
        stops: AktorStops::WhenDropped,
        ..AktorTaskSetup::from("chat")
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

For Tokio sockets and timers, give the app your runtime once. Its runners use it too.

```rust,ignore
let app = aktor_app_on(AktorRuntime::Tokio(handle), setup);
```

Aktor reuses workers on desktop and in a browser with shared memory. The closure, its result and `end` have to be `Send`. On desktop any worker can resume the task after an await, so the future has to be `Send` too. Drop your `Rc` before the await or create it on [a thread of its own](#a-thread-of-its-own). In the browser a task stays on one worker and can keep JS objects across awaits.

Pass `thumbnail` as a regular function so it runs separately from `read_inbox`. Resize the photo inside `read_inbox` and that worker can't do anything else until the resize finishes. As with [`aktor_blocking`](#aktor_blocking), a regular function with `MustFinish` or `MustStart` gets its own thread.

On a page without workers or on Embassy the tasks take turns on the local executor. A long calculation holds up everything else until it yields.

### A thread of its own

Use `.await` when one task needs another. If every worker blocks on a channel waiting for a decoder, nobody can start the decoder. Give the sound loop its own thread so it can play through a busy queue.

```rust,ignore
aktor_task(
    &app,
    AktorTaskSetup::new("speakers", AktorTaskKind::Thread),
    async move |_| serve_speakers(sound).await,
    |went| if let Some(report) = went.report() {
        show_error(report);
    },
);
```

- `Tokio(handle)` runs the future on Tokio itself, so the future has to be `Send`
- `TokioThread` makes a thread with its own runtime
- `TokioThreadOn(handle)` makes a thread that uses your runtime for sockets and timers, cheaper with dozens of threads
- [In the browser](https://github.com/Viterkim/aktor/blob/main/aktor/docs/browser.md), `Thread` gives the task its own worker, `BrowserShared { workers: 4 }` shares four workers and `BrowserLocal` keeps it where you started it

The kind is a type, so a function that returns a setup names it.

```rust,ignore
fn speakers() -> AktorTaskSetup<AktorTaskKind::Thread> { .. }
```

## Result

Pass `AktorReturn` for `end` to get an `AktorWork<T, E>` with a handle and an `AktorAnswer<T, E>`. Return `()` or a `Result` directly. Use `AktorDone(film)` for a value when nothing can fail.

```rust,ignore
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

### Wait until it's open

Use `aktor_open` to wait for the sample rate.

```rust,ignore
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

### Waiting with a limit

Pass `&mut answer` so you can carry on waiting after the timeout.

```rust,ignore
let mut answer = aktor_beside("audio devices", list_devices, AktorReturn).answer;

loop {
    match aktor_wait_for(Duration::from_secs(6), &mut answer).await {
        AktorWaited::Ready(result) => break show(result.er(())?),
        AktorWaited::TimedOut => show_reading(),
        AktorWaited::Stopped => break,
    }
}
```

Stopping a `CanBeCut` task interrupts the wait with `Stopped`. A `MustFinish` task can keep waiting during shutdown.

Without async use `aktor_block_for(duration, &mut answer)` or just `aktor_block_on(answer)` without a limit.

## aktor_latest

Pick up the newest frame and skip the ones you missed.

```rust
use aktor::aktor_latest;

let (mut frames, mut newest) = aktor_latest();
frames.send(1);
let old = frames.send(2);

assert_eq!(old, Some(1));
assert_eq!(newest.take(), Some(2));
```

`send` returns the unread frame so you decide where to drop it. If the reader's gone (`frames.is_finished()`) you get your own frame back.

- `newest.take()` returns `Some(frame)` or `None` right away.
- `newest.next().await` or `newest.wait()` on a thread returns `AktorWait::Ready(frame)`, `WriterGone` when the writer's gone and there's nothing left to read, or `Stopped` on stop.

To add up the scrolling between reads use `scroll.change(|total| *total.get_or_insert(0) += delta)`.

### Waiting on several

Share a bell to wake up when either one changes. A writer rings it on drop so check `is_finished()` on both readers. `bell.next().await` returns `false` on stop.

```rust,ignore
let mut bell = AktorBell::new();
let (camera, mut frames) = aktor_latest_with::<Frame>(&bell);
let (window, mut sizes) = aktor_latest_with::<Size>(&bell);

start_camera(camera);
watch_window(window);

while bell.next().await {
    if let Some(size) = sizes.take() {
        resize(size);
    }

    if let Some(frame) = frames.take() {
        draw(frame);
    }

    if frames.is_finished() && sizes.is_finished() {
        break;
    }
}
```

In your own queue use `bell.ringer()` and call `ring()` on each send and when the last sender drops.

`wait_for(duration)` and `next_for(duration).await` return `AktorRang::Yes`, `TimedOut` or `Stopped`. If you're pacing frames use `wait_until(next)` with an `AktorInstant` so the time you spend drawing doesn't add up.

When a native sound callback sends a value or rings a bell use `wait()` or `wait_for()` on the other end. Waking an async task can run executor code in the callback.

## Calling your functions

Put `#[aktor]` on your query and pass the [database handle](#the-app) to run it on the actor. Returning `Err` only fails that query.

```rust
use aktor::aktor;
use rusqlite::Connection;

#[aktor]
pub fn insert_user(db: &Connection, name: String) -> rusqlite::Result<i64> {
    db.execute("INSERT INTO user (name) VALUES (?)", [&name])?;

    Ok(db.last_insert_rowid())
}
```

Call it with `let id = insert_user(&users, "Katten".into()).await?;`.

Handles are cheap to clone. Use `.into_future()` to move the call into `tokio::spawn` without borrowing the handle.

```rust,ignore
tokio::spawn(insert_user(&users, "Katten".into()).into_future());
```

### Calling another query (transactions)

Just pass the transaction. Don't call your own handle or you'll queue behind yourself and deadlock.

```rust,ignore
#[aktor]
pub async fn insert_users(db: &mut Connection, names: Vec<String>) -> rusqlite::Result<()> {
    let transaction = db.transaction()?;

    for name in names {
        insert_user(&transaction, name).await?;
    }

    transaction.commit()
}
```

### Push

In a sync callback you can queue the call now and await the reply later.

```rust,ignore
let reply = insert_user(&users, "Katten".into()).push();

let id = reply.await?;
```

Pushed calls run in order even if you drop the replies. In a draw loop use `let mut reply` and check `reply.try_take()` each frame.

`.push()` ignores capacity and can overtake a call waiting for room. If more than 64 pushed calls (or your capacity if higher) sit without progress for the grace period, the next push closes the app or runner. `Wait` lets them pile up forever.

### Timeout

The 3 seconds include the time in the queue.

```rust,ignore
let result = tokio::time::timeout(Duration::from_secs(3), kick(&lobby, peer)).await;
```

The timeout drops `kick`, cancelling it if it's queued. If it already started you just lose the reply. To keep it queued, pass `kick(&lobby, peer).push()` to the timeout.

### Latest input

```rust,ignore
#[aktor]
fn find_users(db: &mut Connection, text: String) -> rusqlite::Result<Vec<User>> {
    // ...
}

let (search, mut results) = find_users(&users, "kat".into()).latest();
on_text_changed(move |text| search.send(text));

while let Some(rows) = results.next().await {
    show_rows(rows?);
}
```

Each `send` replaces any pending input and discards the unread result. If you don't want to search for `"kat"` right away use `find_users::latest(&users)`.

Store `search` as `AktorLatestOf<find_users>` (use `search.stored()` for an empty search on `TokioTask`).

Drop all senders and the loop ends after the last result. If the runner stops with a call pending, you can get `Err(AktorRunnerEnded)` instead.

### Calling an actor from a task

Clone the handle. Set `setup.stops` to `AktorStops::OnlyWithOwner` so you can drop the task handle here. `MustFinish` keeps the database open for the insert on quit.

```rust,ignore
let users = users.clone();
let insert = async move |_| insert_user(&users, "Katten".into()).await;

aktor_task(&app, setup, insert, AktorToApp);
```

### Saving

If you only save on quit you can just [start a thread](#save). To save edits as you go, use `turn` to check what changed (runs on startup and after each call).

Start the disk actor first so it closes last and put the sender from `save::latest(&disk)` in `lobby.disk`.

```rust,ignore
#[aktor]
fn ban(lobby: &mut Lobby, name: String) {
    lobby.saved.bans.insert(name);
}

fn settle(lobby: &mut Lobby) -> AktorNext {
    if lobby.saved != lobby.sent {
        lobby.sent = lobby.saved.clone();
        lobby.revision += 1;
        lobby.disk.send(lobby.revision, lobby.saved.clone());
    }

    AktorNext::AfterCall
}

let lobby = AktorNew { .. }.hooks(AktorHooks {
    turn: Some(settle),
    ..AktorHooks::NONE
});
```

`.latest()` can discard write errors. The [lobby example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/lobby.rs) sends the saved revision or error back through [`aktor_latest`](#aktor_latest) so we can wait for the save before giving the player a new key.

Return `AktorNext::At(time)` to retry between calls (always returning a past time keeps a core busy).

A panic skips `turn` so send any remaining edits in the lobby's `end`. The disk actor can retry the last write in its `end`. Crashes and timeouts show up in the close report.

### Background work

Use `.spawn()` on the handle to run a job alongside the actor's calls. You get an [`AktorAnswer`](#result) (`AktorLocalAnswer` on a local actor).

```rust,ignore
let save = storage.spawn(write_body(file, bytes), AktorAtStop::MustFinish);
let written = save.await.er(())?;
```

The actor waits for this write before `end` even if you drop the answer. You can start a `MustFinish` job in `end` itself. After that the actor can refuse it with `AktorWentError::NeverRan`.

`save.await` gives you the write error, or `on_failure` gets it if you drop the answer. During shutdown a failed `MustFinish` ends up in the [close report](#on_close-and-on_failure) either way.

Inside a call you can start a job without an answer. A refresh can stop as soon as you quit.

```rust,ignore
aktor_spawn(refresh(client), AktorAtStop::CanBeCut, AktorIfItEnds::OwnerGoesOn);
```

If refresh fails, `on_failure` gets the error. The other options, [`OwnerCloses` and `OwnerFails`](#stops-and-if_it_ends), close the app or runner when the job ends on its own.

Use `aktor_spawn_local` on a dedicated thread if the future isn't `Send`. Start any actors the job needs first so it can call them during shutdown.

Inside a call use `aktor_stopping()` to get the same [stop signal](#stop) a thread gets.

### Roles

Give one connection a role so you can't accidentally call `main_count` on the archive.

```rust,ignore
pub struct MainDb;

#[aktor(role = MainDb)]
pub fn main_count(db: &Connection) -> rusqlite::Result<u32> {
    // ...
}

let main_db = AktorRole { role: MainDb, actor: database };
let main_db = aktor_start(&app, main_db).await.er(())?;

let count = main_count(&main_db).await.er(())?;
```

### Test responses (presets)

Use `testing` (enabled by default) to give `insert_user` an answer without opening SQLite.

```rust,ignore
use aktor::testing::{Preset, drive};

let users = Preset::new([insert_user::handler(async |_| Ok(7))]);
let app = aktor_app(AktorAppSetup {
    on_failure: Box::new(|(_, report)| eprintln!("{report}")),
    on_close: Box::new(|_| {}),
    grace: AktorLimit::For(Duration::from_secs(5)),
    process: AktorProcess::KeepRunning,
});
let users = aktor_start(&app, users).await.er_test()?;

let id = drive(&app, insert_user(&users, "Katten".into())).await?;
assert_eq!(id, 7);

app.close_now().await.er_test()?;
```

If a handler is missing or panics, `drive` fails the test with the close report.

To mix presets and real actors use a `type Database` with `#[cfg(test)]` to switch from `Aktor<Connection>` to `Mock<Connection>`.

[App with test presets](https://github.com/Viterkim/aktor/blob/main/aktor/examples/presets.rs)

[SQLite example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/sqlite/main.rs)

[Request example](https://github.com/Viterkim/aktor/blob/main/aktor/examples/guide.rs)

## Setup and cleanup errors

In `start`, `end`, threads, tasks and `close_with` you can use your normal `Result` (std errors, thiserror, anyhow), an `ErResult` or a pair `(E, String)` with your error and the report.

On failure `aktor_start` returns `(AktorStartError<E>, String)`. Use `.er(())?` with er. Without er you can log the report and pass the error on.

```rust,ignore
let users = aktor_start(&app, users_actor()).await.map_err(|(err, report)| {
    tracing::error!("{report}");
    err
})?;
```

- `Failed(error)` for the error from your `start`.
- `NeverRan` for an invalid setup or a thread that couldn't start.
- `Crashed` for a panic during startup.
- `Stopped` when the app or runner is closing.

If you need an extra value from `start` use `AktorStart::Opened` (`TryOpened` if it can fail). Return `AktorOpened { state, opened: ready }` and you'll get `(handle, ready)` from `aktor_start` like in the [SQLite worker](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md).

## on_close and on_failure

With `KeepRunning`, `close_now().await` gives you the same `Result` as `on_close`, so only print it once. With `Exit` print it in `on_close` because `close_now().await` never returns.

These failures go in the close report.

- A panic or error from `run` or an error passed to `close_with`
- An actor panic or an error from the actor's `end` (just passing on a [stop you asked for](#closing-the-app) is quiet)
- A job, thread or task that fails with `OwnerCloses` or ends on its own with `OwnerFails` (in a runner this closes just the runner)
- A failed `MustFinish` during shutdown or a timeout

`on_failure` reports failures outside the close report.

- A failed [`aktor_spawn` or `aktor_spawn_local`](#background-work) job with `OwnerGoesOn`
- A failed thread or task with `AktorToApp`
- A failure in an [answer](#result) you dropped unread
- A [runner](#runners) with `ToApp` or an unread `Return` report
- A panic in a thread or task's `end`
- A call after close
- An error from `run` or passed to `close_with` after `on_close` starts

With `OwnerGoesOn` and your own `end`, handle the thread or task error there. A panic in `end` goes to `on_failure`.

```rust,ignore
on_failure: Box::new(move |(failure, report)| {
    if failure.what == AktorWhat::Thread && failure.how == AktorHow::Crashed {
        popup(format!("The thread {} crashed", failure.name));
    }

    log(report);
}),
```

Don't wait for shutdown inside `on_failure`, shutdown waits for `on_failure`. If you have your own panic hook install it before starting the app or you lose the panic location in the report.

## Closing the app

A crash in one of the app's actors and an explicit quit go through the same close path. Runners stop first, then the app's actors finish their calls, jobs and `end` in reverse start order.

`aktor_run` closes the app when `run` is done. To quit from somewhere else use a clone. `close_with` takes a result you already have and starts closing right away.

```rust,ignore
let signal_app = app.clone();
tokio::spawn(async move {
    drop(signal_app.close_with(tokio::signal::ctrl_c().await));
});

aktor_run(app, run).await.er(())?;
```

Dropping an `AktorApp` doesn't close it. Dropping the `aktor_run` future requests a close without waiting, even before its first poll.

If `run` fails with `AktorRunnerEnded` because you hit Ctrl+C (or a window thread with `OwnerCloses` returned `Ok(())`), the app still closes cleanly. Keep the original error when wrapping it with `.er(..)` or `Error::source()` so aktor can tell it came from the quit. Real failures (and failed `MustFinish` saves) still fail the close.

On a server handle SIGTERM and finish requests first (e.g. axum's `with_graceful_shutdown`) or they can hang waiting for the database.

`grace: AktorLimit::For(duration)` is for the whole shutdown. One stuck call can use it all up so the database misses `end`. The report lists what might be running or unsaved.

`AktorProcess::Exit` exits after `on_close` with code 0 on success or 1 on failure. A stuck thread can force a hard kill (137 in a Linux shell). Use `AktorProcess::KeepRunning` in tests or when you have work to do after the actors close.

If the database crashed a query can wait forever, so put a timeout on queries in another actor's `end`. For a socket read use `select!` with `aktor_stopping().stopped()`.

### Who's still running

On desktop and servers you can log each actor, job, thread or task that hasn't stopped in 2 seconds (including in runners).

```rust,ignore
aktor_on_slow_stop(&app, Duration::from_secs(2), |work| eprintln!("{work}"));
```

To show the list yourself call `app.running()`, `runner.running()` or `closing.running()` (from `let closing = app.close_now()`). Each `AktorRunning` has `at` for the current phase and `stopping` for the stop time.

Use `AktorLimit::Wait` and `AktorProcess::KeepRunning` to let the user decide when to quit.

## More threads

### aktor_beside

Start a thread outside the app if you can afford to lose the work on exit.

```rust,ignore
aktor_beside("old thumbnails", move || fs::remove_dir_all(folder), |went| {
    if let Some(report) = went.report() {
        log::warn!("{report}");
    }
});
```

You can drop the handle right away. If you use `AktorToApp` or drop the answer unread, errors go to the first open app or stderr.

### aktor_after

```rust,ignore
let slow = aktor_after(Duration::from_secs(10), || eprintln!("Still waiting for the lock"));
let lock = file.lock()?;
drop(slow);
```

Drop the guard to cancel a pending warning. Once the timer thread removes the callback from the queue, dropping the guard won't cancel the callback or wait for it to finish.

### A program without async

Use `std_thread` and keep one thread for all your edits or two writes can finish in the wrong order.

```rust,ignore
let save = AktorThreadSetup {
    name: "save drawing".into(),
    kind: AktorThreadKind::Std,
    stops: AktorStops::OnlyWithOwner,
    if_it_ends: AktorIfItEnds::OwnerGoesOn,
    at_stop: AktorAtStop::MustFinish,
};

let (mut changed, mut newest) = aktor_latest::<Vec<u8>>();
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

On each edit `changed.send(drawing.clone())` replaces the pending drawing. With `MustFinish`, `newest.wait()` returns the last pending drawing when you call `aktor_block_on(app.close_now())`.

You can also run an [actor without async](#without-async).

## Other executors

Choose the actor's `AktorKind` in the app or runner.

- `TokioThread` and `TokioTask` with `tokio`
- `StdThread` with `std_thread`
- `BrowserLocal` on the current page or worker with `browser_local` (start it on the thread that made the app or runner)
- `BrowserThread` on [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md) with `browser_threads` (only `kind` needs a cfg)
- [Web Workers](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md) with `web_workers`
- `TokioLocal` with `tokio` and `local` keeps state on a Tokio `LocalSet` (keep driving it through close)
- With `bevy`, `BevyLocal` runs on the local Bevy executor and `BevyTask` on a Bevy task pool (keep ticking the pools through startup and shutdown)

Save edits as you go in the browser. Closing the tab can kill every worker without running `end`.

### Your own executor

Give `aktor_local_app` your own `clock` and `spawn` for [`Local`](https://github.com/Viterkim/aktor/blob/main/integrations/wasm/README.md), `Custom` and [Embassy](https://github.com/Viterkim/aktor/blob/main/integrations/embassy/README.md). `EmbassyLocal` runs on the board's local executor. For calls from another core use `EmbassyCrossCore` with the `embassy_cross_core` feature.

For a custom loop on a `LocalSet` enable `local` and `tokio` and poll `local::serve` alongside your own work.

```rust,ignore
use std::pin::pin;
use tokio::{task::spawn_local, time::interval};

async fn monitor(inbox: AktorInbox<'_, Meter>) {
    // Pin it once outside the loop so a tick can't cancel a running call
    let mut serving = pin!(local::serve(inbox));
    let mut tick = interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = &mut serving => break,
            _ = tick.tick() => println!("still here"),
        }
    }
}

let meter = AktorNew {
    name: "meter".into(),
    kind: AktorKind::Custom { serve: monitor },
    start: AktorStart::Ready(async || Meter(0)),
    end: (),
};

let app = aktor_local_app(AktorLocalAppSetup {
    failure_ids: aktor_failure_ids(),
    on_failure: |(_, report)| eprintln!("{report}"),
    clock: local::clock::Tokio,
    spawn: |driver| {
        spawn_local(driver);
    },
    start: async |app| app.start(meter, ()).await,
    on_close: |closed| if let Err((_, report)) = closed { eprintln!("{report}") },
    grace: AktorLimit::For(Duration::from_secs(5)),
}).await.er(())?;
```

## Links

[SQLite in a Web Worker with its own memory](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md)

[Remote services](https://github.com/Viterkim/aktor/blob/main/aktor-remote/README.md)

[Embassy, on a board without std](https://github.com/Viterkim/aktor/blob/main/integrations/embassy/README.md)

[pakke, the binary format for workers and remote calls](https://github.com/Viterkim/pakke)
