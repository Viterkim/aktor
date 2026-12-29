# In the browser

## Thread

Enable `browser_local` to [draw](#drawing) or run [tasks on the page](#on-the-thread-youre-on). Threads, shared tasks and audio worklets need `browser_threads` and [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md).

A browser thread is a Web Worker sharing your Rust heap. Use the same [threads and tasks](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md) as on desktop, just change the `kind`.

- `AktorThreadKind::Browser` for blocking work like decoding
- `AktorThreadAsyncKind::Browser` for async work on its own worker
- `AktorTaskKind::BrowserShared { workers: 4 }` to share workers
- `AktorTaskLocalKind::Browser` to stay on this thread

Use `AktorProcess::KeepRunning` and `app.close_now().await` on Quit. Don't rely on `end` for saves, closing the tab can kill every worker.

## Canvas or port

`OffscreenCanvas` isn't `Send` so we send a ticket for it (enable `HtmlCanvasElement` and `OffscreenCanvas` in `web-sys`).

```rust
let offscreen = canvas.transfer_control_to_offscreen()?;
let ticket = aktor_ticket(offscreen).er_report()?;
let (mut frames, newest) = aktor_slot::<Frame>();

let AktorWork { handle: painter, answer } = aktor_thread_async(
    &app,
    AktorThreadAsyncSetup {
        name: "painter".into(),
        kind: AktorThreadAsyncKind::Browser,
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

Keep `painter` in the window! Drop stops it and you'll need a new canvas to start over.

Use `AktorReturn` to show errors on the page (no `document` in the worker where `end` normally runs).

```rust
wasm_bindgen_futures::spawn_local(async move {
    match answer.await {
        Ok(()) | Err((AktorWentError::Stopped, _)) => {}
        Err((_, report)) => show_error(&report),
    }
});
```

Ports and streams work the same way. Call `ticket.take().await` in an async thread, task, actor `start` or call. A blocking thread can't receive the page's reply.

```rust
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

```rust
async fn paint_loop(canvas: OffscreenCanvas, mut newest: AktorSlotReader<Frame>) {
    aktor_browser_frames(move |time| {
        if let Some(frame) = newest.take() {
            paint(&canvas, frame, time);
        }
    }).await;
}
```

## Shared tasks

Each download stays on one worker so you can keep JS objects across awaits.

```rust
let download = aktor_task(
    &app,
    AktorTaskSetup {
        name: "download".into(),
        kind: AktorTaskKind::BrowserShared { workers: 4 }, // Up to 4 for the whole app
        stops: AktorStops::OnlyWithOwner,
        if_it_ends: AktorIfItEnds::OwnerGoesOn,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| fetch_film(url).await,
    AktorReturn,
);

let film = download.answer.await.er(())?;
```

Don't decode the film here, you'd block the other downloads on that worker. Use [`aktor_blocking`](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md#aktor_blocking) for one picture or `aktor_thread` for the whole loop.

## On the thread you're on

Use `aktor_task_local` for a socket you opened on the page. Then `end` runs there and `show_error` can use `document`.

```rust
aktor_task_local(
    &app,
    AktorTaskLocalSetup {
        name: "socket".into(),
        kind: AktorTaskLocalKind::Browser,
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

## Workers get used again

Reset thread locals on startup or you can get the last thread's values. `spawn_local` keeps the worker busy. Only the page can open a worker.

## Crashes

After a task panics, [`panic=unwind`](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md#catching-panics) lets other tasks keep running. A panic with `panic=abort`, running out of memory, a stack overflow or `unreachable` kills the whole worker.

On a crash `end` receives `AktorWent::Crashed` (on the page if the worker died). A dead worker's locks stay locked until reload.

## Audio in the browser

Create or resume your `AudioContext` in the Play click handler or the browser can keep it silent. An `AudioWorklet` reads straight from the decoder's buffer without waiting for the page.

```rust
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

Keep `player` and `decoder` alive. Check the decoder's `end`, a crash just sounds like silence.

Drop `player` to stop playback or await `player.close_now()` for disconnect. Closing the context stops all its players. A normal stop returns `AktorWentError::Stopped`.

The first closure gets the sample rate and returns the audio callback. Each block has interleaved samples (left, right, left, right). The last argument is the block's first frame number.

Input is empty if nothing's connected. Output starts at zero.

You have about 3 ms for 128 frames at 48 kHz. Never wait, allocate, free memory or take a lock in the callback. Aktor normally drops it on the page so it has to be `Send`. A Wasm trap skips the destructor and you'll need a new audio context.

### How much to queue

`aktor_samples` rings the bell before the first `push` (same on desktop). Use `wait()` in an `aktor_thread`. The page can't block, use `next().await` there.

```rust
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

Use `gains.borrow()` for the latest settings. The writer gets the old `Vec` back so you don't free it in the audio callback.

An `f32` has nothing to free so the meter can just use a slot (`meter.next().await` on the page).

```rust
let (mut volume, mut gains) = aktor_audio_settings::<Vec<f32>>();
let (mut levels, mut meter) = aktor_slot::<f32>();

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

[The same SQLite query with tokio-rusqlite and Aktor](https://github.com/Viterkim/aktor/blob/main/aktor/docs/compare-libs.md)

[Remote services](https://github.com/Viterkim/aktor/blob/main/aktor-remote/README.md)

[Performance](https://github.com/Viterkim/aktor/blob/main/aktor/docs/performance.md)

[Changelog](https://github.com/Viterkim/aktor/blob/main/changelog.md)
