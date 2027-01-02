# In the browser

Enable `browser_local` to [draw](#drawing) or run [tasks on the page](#on-the-thread-youre-on). With `browser_threads` and [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md), Aktor shares Web Workers between tasks. You'll need that build for dedicated threads and audio worklets too.

## Shared tasks

```rust,ignore
let download = aktor_task(&app, "download", move |_| fetch_film(url), AktorReturn);
let film = download.answer.await.er(())?;
```

Each download stays on one worker, so you can keep JS objects across awaits. Decoding the film there would block other downloads on that worker. Start another task with a regular function for one picture, like `move |_| decode(bytes)`, or give the whole loop its own worker with `aktor_thread` and `AktorThreadKind::Browser`.

Use `AktorProcess::KeepRunning` and `app.close_now().await` on Quit. Don't rely on `end` for saves, closing the tab can kill every worker.

## Canvas or port

`OffscreenCanvas` isn't `Send` so we send a ticket for it (enable `HtmlCanvasElement` and `OffscreenCanvas` in `web-sys`).

```rust,ignore
let offscreen = canvas.transfer_control_to_offscreen()?;
let ticket = aktor_ticket(offscreen).er_report()?;
let (mut frames, newest) = aktor_latest::<Frame>();

let AktorWork { handle: painter, answer } = aktor_task(
    &app,
    AktorTaskSetup {
        name: "painter".into(),
        kind: AktorTaskKind::Thread,
        stops: AktorStops::WhenDropped,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| -> ErResult<(), PaintErr> {
        let canvas = ticket.take().await.er(())?;

        paint_loop(canvas, newest).await;
        Ok(())
    },
    AktorReturn,
);
```

Keep `painter` in the window! Dropping it stops the worker and you'll need a new canvas to start over.

The worker has no `document`, so we used `AktorReturn` to read the error on the page.

```rust,ignore
wasm_bindgen_futures::spawn_local(async move {
    match answer.await {
        Ok(()) | Err((AktorWentError::Stopped, _)) => {}
        Err((_, report)) => show_error(&report),
    }
});
```

Ports and streams work the same way. Call `ticket.take().await` in a task, actor `start` or call. A blocking thread can't receive the page's reply.

```rust,ignore
#[aktor]
async fn set_microphone(phone: &mut Phone, stream: AktorTicket<ReadableStream>) -> ErResult<(), PhoneErr> {
    phone.microphone = stream.take().await.er(())?;
    Ok(())
}

set_microphone(&phone, aktor_ticket(stream).er(())?).await.er(())?;
```

Make stream tickets on the page or a sleeping worker can stall the stream. The microphone track stays on the page, so call `track.stop()` there when you're done.

## Drawing

Don't send a ticket per frame, you'd have to wait for the page every time. Use `frames.send(frame)` in the decoder.

Draw inside `requestAnimationFrame` with `aktor_browser_frames` (time in milliseconds, runs until you stop the painter). If you `.await` the frame and draw afterwards Chromium can show it a whole refresh late.

```rust,ignore
async fn paint_loop(canvas: OffscreenCanvas, mut newest: AktorLatestReader<Frame>) {
    aktor_browser_frames(move |time| {
        if let Some(frame) = newest.take() {
            paint(&canvas, frame, time);
        }
    }).await;
}
```

## On the thread you're on

Even with `browser_threads`, you can keep a task on the page with `BrowserLocal`. Start it there so it can use the socket you opened and `show_error` can use `document`.

For a `BrowserLocal` actor, call `aktor_start` on the thread that created its app or runner. Another thread can't reach its JS objects during shutdown, so the start returns `NeverRan`.

```rust,ignore
aktor_task(
    &app,
    AktorTaskSetup {
        name: "socket".into(),
        kind: AktorTaskKind::BrowserLocal,
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| read_messages(socket).await,
    |went| if let Some(report) = went.report() {
        show_error(report);
    },
);
```

## Worker reuse

Only the page can open a worker. Tasks on the same worker share its thread locals, even while one is waiting for a reply. Keep your own data in the task. A task you start with `spawn_local` keeps the worker busy.

## Crashes

After a task panics, [`panic=unwind`](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md#catching-panics) lets other tasks keep running. A panic with `panic=abort`, running out of memory, a stack overflow or `unreachable` kills the whole worker.

If the worker dies, the page calls `end` for each task it lost. In `AktorWent::Crashed(report)`, `report.worker_crash()` gives you the same crash as `answer.worker_crash()`. Call `crash.take_report()` to show one report for all of them. Only the first call gets it. A dead worker's locks stay locked until reload.

## Audio in the browser

Create or resume your `AudioContext` in the Play click handler or the browser can keep it silent. An `AudioWorklet` reads straight from the decoder's buffer without waiting for the page.

```rust,ignore
let room = AktorBell::new();
let (writer, mut samples) = aktor_samples(2_400, 2, &room);
let decoder = start_decoder(writer, room);

let AktorAudioWorklet { handle: player, answer } = aktor_browser_audio_worklet(
    AktorBrowserAudioWorkletSetup {
        name: "voices".into(),
        context: &context,
        input_channels: 0,
        output_channels: 2,
    },
    move |_rate| {
        move |_: &[f32], output: &mut [f32], _frame: u64| {
            let block = samples.read(output);

            if block.missing != 0 {
                gaps.fetch_add(block.missing, Ordering::Relaxed);
            }
        }
    },
    AktorReturn,
).await.er_report()?;

player.node.connect_with_audio_node(&context.destination())?;

wasm_bindgen_futures::spawn_local(async move {
    if let Err((AktorWentError::Crashed, report)) = answer.await {
        show_error(&report);
    }
});
```

Keep `player` and `decoder` alive. Check the decoder's `end` because a crash just sounds like silence.

Drop `player` to stop playback or await `player.close_now()` for disconnect. Closing the context stops all its players. A normal stop returns `AktorWentError::Stopped`.

The first closure gets the sample rate and returns the audio callback. Each block has interleaved samples (left, right, left, right). The last argument is the block's first frame number.

Input is empty if nothing's connected. Output starts at zero.

You have about 3 ms for 128 frames at 48 kHz. Never wait, allocate, free memory or take a lock in the callback. Aktor normally drops it on the page so it has to be `Send`. A Wasm trap skips the destructor and you'll need a new audio context.

### How much to queue

`aktor_samples` rings the bell before the first `push` (same on desktop). Use `wait()` in an `aktor_thread`. The page can't block, use `next().await` there.

```rust
use aktor::{AktorBell, AktorSampleWriter};

fn play_song(mut writer: AktorSampleWriter, mut room: AktorBell, mut rest: &[f32]) {
    while !rest.is_empty() && room.wait() && !writer.is_finished() {
        rest = writer.push(rest);
    }
}
```

`push` returns the slice that didn't fit and keeps a partial stereo frame until you push the other channel.

Filling all 2,400 frames adds 50 ms at 48 kHz. On a call, queue a block and add more if `block.missing` is nonzero during playback. `queued()` and `block.missing` count frames, including in stereo.

Reading from an empty buffer won't wake the decoder. Give the packet sender a `room.ringer()` and call `ring()` after queuing a packet.

When switching speakers call `writer.clear()` and discard `rest`. A block already being copied can finish (check `block.cut` on the next read to fade).

For microphone input put the writer in the callback and wait on the bell in the encoder.

### Settings and meters

Read the latest settings with `gains.borrow()`. The writer drops the previous `Vec` so the audio callback can switch settings without freeing memory.

An `f32` has nothing to free so the meter can just use `aktor_latest` (`meter.next().await` on the page).

```rust,ignore
let (mut volume, mut gains) = aktor_audio_settings::<Vec<f32>>();
let (mut levels, mut meter) = aktor_latest::<f32>();

// On the page
volume.send(vec![0.5, 0.8]);

// In the callback
if let Some(gains) = gains.borrow() {
    apply_gains(output, gains);
}

levels.send(peak(output));
```

## Links

[Good and bad](https://github.com/Viterkim/aktor/blob/main/aktor/docs/good-and-bad.md)

[SQLite in a Web Worker with its own memory](https://github.com/Viterkim/aktor/blob/main/integrations/worker/README.md)

[Remote services](https://github.com/Viterkim/aktor/blob/main/aktor-remote/README.md)

[SQLite with tokio-rusqlite and Aktor, plus benchmarks](https://github.com/Viterkim/aktor/blob/main/aktor/docs/compare.md)

[Changelog](https://github.com/Viterkim/aktor/blob/main/changelog.md)
