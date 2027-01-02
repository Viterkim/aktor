# Aktor

Pass a regular or async function to `aktor_task` and Aktor decides where to run it. The [same code](integrations/squares/app.rs) runs on desktop, in the browser and on an Embassy board.

```rust
let task = aktor_task(&app, "square", move |_| AktorDone(square(value)), AktorReturn);
let squared = task.answer.await?;
```

Use `aktor_thread` for a blocking loop like a video decoder. When one actor owns a database, put `#[aktor]` on the functions you call on it.

Who owns the actor decides what happens if it crashes.

- Put the database in an `AktorApp` if you can't run without it. A crash closes the app, so you don't have to handle "database gone" on every query.
- Give each open tab its own `AktorRunner` if you can lose one and keep going. Calls through the runner return `Err(AktorRunnerEnded)` when it stops before you get a reply.

```toml
[target.'cfg(not(target_family = "wasm"))'.dependencies]
aktor = { version = "0.0.21", features = ["std_thread"] }

[target.'cfg(target_family = "wasm")'.dependencies]
aktor = { version = "0.0.21", features = ["browser_threads"] }
```

The preview uses [shared memory](integrations/threads/README.md#build) for browser threads. For tasks on the page alone, use `browser_local`.

## A preview that keeps up with your typing

We have a text box and a picture of the text next to it. The preview blocks waiting for text and again while it draws, so we give it a thread of its own. When you type faster than we can draw, we only care about the newest text.

### setup.rs

The [setup](integrations/preview/src/setup.rs) picks the thread and runs `start()` on each platform.

```rust
use aktor::*;

#[cfg(not(target_family = "wasm"))]
pub const THREAD: AktorThreadKind = AktorThreadKind::Std;
#[cfg(target_family = "wasm")]
pub const THREAD: AktorThreadKind = AktorThreadKind::Browser;

// A page has no process to exit
#[cfg(not(target_family = "wasm"))]
pub const PROCESS: AktorProcess = AktorProcess::Exit;
#[cfg(target_family = "wasm")]
pub const PROCESS: AktorProcess = AktorProcess::KeepRunning;
```

### preview.rs

```rust
use aktor::*;

pub struct Picture {
    pub text: String,
    pub pixels: Vec<u8>,
}

pub fn preview(mut text: AktorLatestReader<String>, mut pictures: AktorLatestWriter<Picture>) {
    while let AktorWait::Ready(text) = text.wait() {
        let pixels = render(&text, 64);
        pictures.send(Picture { text, pixels });
    }
}
```

`aktor_latest` holds one value. Type "kat" and then "katten" while the worker is drawing and the next `wait()` gives it just "katten". When there's no new text, `wait()` sleeps.

The picture carries its text so the window can tell what it's a picture of.

### main.rs

In `run` we start the preview thread and give the window the other end of each channel.

```rust
use aktor::*;
use preview::preview;
use std::time::Duration;
use window::Window;

fn main() {
    setup::run(start());
}

async fn start() {
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| setup::show_error(&report)),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                setup::show_error(&report)
            }
        }),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: setup::PROCESS,
    });

    drop(aktor_run(app, run).await); // on_close has already shown the report
}

async fn run(app: &AktorApp) {
    let (typed, text) = aktor_latest();
    let (pictures, newest) = aktor_latest();

    let worker = aktor_thread(
        app,
        AktorThreadSetup {
            name: "preview".into(),
            kind: setup::THREAD,
            stops: AktorStops::WhenDropped, // Dropping `worker` stops the thread
            if_it_ends: AktorIfItEnds::OwnerGoesOn, // The app stays open if the thread ends or crashes
            at_stop: AktorAtStop::CanBeCut, // Nothing to save, so a stop skips whatever is waiting
        },
        move |_| preview(text, pictures),
        AktorToApp, // Send a crash to on_failure
    );

    let window = Window { typed, newest, shown: None, worker };
    event_loop(window).await;
}
```

When `run` returns, `aktor_run` closes the app and waits for the threads up to the five second limit.

### window.rs

Nothing in here blocks, so you can call it straight from your event loop.

```rust
use crate::preview::Picture;
use aktor::*;

pub struct Window {
    pub typed: AktorLatestWriter<String>,
    pub newest: AktorLatestReader<Picture>,
    pub shown: Option<Picture>,
    pub worker: AktorWorkHandle,
}
impl Window {
    pub fn on_text(&mut self, text: &str) {
        self.typed.send(text.into());
    }

    pub fn on_frame(&mut self) {
        if let Some(picture) = self.newest.take() {
            self.shown = Some(picture);
        }
    }
}
```

Dropping the window wakes the worker if it's waiting for text. If it's drawing, it finishes that picture before it stops.

## Now add an Export button

The preview can skip a few edits. When you press Export you want a file with the exact text you had when you clicked. That's a call.

```rust
use crate::{preview::render, setup};
use aktor::*;

pub struct Exporter {
    pub made: u32,
}

pub struct Export {
    pub name: String,
    pub pixels: Vec<u8>,
}

#[aktor]
pub fn export(exporter: &mut Exporter, text: String) -> Export {
    exporter.made += 1;

    Export {
        name: format!("{text}-{}.raw", exporter.made),
        pixels: render(&text, 1024),
    }
}
```

`Exporter` lives on its own thread and runs one call at a time, so there's no lock around `made`. `setup.rs` gets one more line per platform.

```rust
#[cfg(not(target_family = "wasm"))]
pub const ACTOR: AktorKind::StdThread = AktorKind::StdThread;
#[cfg(target_family = "wasm")]
pub const ACTOR: AktorKind::BrowserThread = AktorKind::BrowserThread;
```

```rust
pub fn exporter() -> impl AktorDefinition<Aktor<Exporter>> {
    AktorNew {
        name: "exporter".into(),
        kind: setup::ACTOR,
        start: AktorStart::Ready(async || Exporter { made: 0 }),
        end: (), // Or a function for cleanup
    }
}
```

Start it in the app, then call `export` like any other async function. Pass `&mut Exporter` to run it directly. You use `.await` either way.

`run` can fail now, so it returns a `Result`. A `?` in there still closes the app and `on_close` gets your error. Here i use [er](https://github.com/Viterkim/er) (`er = "0.14"` with the `macros` feature) to keep the report with the error.

```rust
use er::*;
use exports::{export, exporter};

#[derive(Er)]
struct RunErr;
async fn run(app: &AktorApp) -> ErResult<(), RunErr> {
    let exporting = aktor_start(app, exporter()).await.er(())?;

    let file = export(&exporting, "katten".into()).await;
    println!("{} ({} pixels)", file.name, file.pixels.len());
    Ok(())
}
```

## The same thing in a tab

Say every open document gets its own exporter and you can close the document halfway through an export. Now it can be gone while the app is fine, so it goes in a runner.

```rust
let runner = aktor_runner(AktorRunnerSetup::InApp { app, on_close: AktorOnClose::ToApp });
let tab = aktor_start(runner, exporter()).await.er(())?;

match export(&tab, "katten".into()).await {
    Ok(file) => println!("{} ({} pixels)", file.name, file.pixels.len()),
    Err(AktorRunnerEnded) => {} // The runner stopped before the reply
}
```

Pass the runner by value and `aktor_start` gives it back with the exporter inside. Keep that `AktorRunnerOf<Exporter>` in the tab. Dropping the tab stops the exporter. If the exporter crashes, `ToApp` sends the report to `on_failure` and the other tabs keep working.

The [example](integrations/preview/src/main.rs) simulates typing and exporting without opening a window. Run it with `cargo run --manifest-path integrations/Cargo.toml -p preview`.

## When something breaks

If the app's exporter panics, `aktor_run` drops `run` so it won't wait forever for the file. As on a normal quit, the runners stop first, then the app's actors run `end` in reverse start order. `on_close` gets one report.

```text
Shutdown failed
AktorFailureSource::Actor { name: "exporter", kind: StdThread, phase: AktorPhase::Call { name: "preview::exports::export" } } @ src/main.rs:60:21
`- panicked at src/exports.rs:15:5: nothing to export
```

A startup error comes back from `aktor_start`. You can retry it. Here we pass it on with `?`, so `run` returns and the app closes.

## Docs

[Reference](aktor/docs/reference.md)

[In the browser, canvas, drawing and sound](aktor/docs/browser.md)

[Good and bad](aktor/docs/good-and-bad.md)

[SQLite with tokio-rusqlite and Aktor, plus benchmarks](aktor/docs/compare.md)

[Changelog](changelog.md)

## Links

[Docs.rs](https://docs.rs/aktor/latest/aktor/)

[Crates.io](https://crates.io/crates/aktor)

[Lib.rs](https://lib.rs/crates/aktor)

[GitHub Repo](https://github.com/Viterkim/aktor)
