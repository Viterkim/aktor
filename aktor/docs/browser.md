# In the browser

Threads, shared tasks and audio worklets need `browser_threads` and a build with [shared Wasm memory](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md). For [`aktor_task_local`](#on-the-thread-youre-on) and [drawing](#drawing) on the page, `browser_local` is enough.

## Thread

[Threads and tasks](https://github.com/Viterkim/aktor/blob/main/aktor/docs/threads-and-tasks.md) are the same as on desktop with another `kind`. A thread is a Web Worker that shares your memory.

- `AktorThreadKind::Browser` for a loop that never waits for the browser, like a decoder
- `AktorThreadAsyncKind::Browser` for async code and for JS objects, like a painter
- `AktorTaskKind::BrowserShared { workers: 4 }` for many small ones, like downloads
- `AktorTaskLocalKind::Browser` in [`aktor_task_local`](#on-the-thread-youre-on) for something that can't leave the thread you're on

For the first three, `end` normally runs on the worker and there's no `document` there. Send what you want to show to the page, or await `result()` there.

Use `AktorProcess::KeepRunning` and await `app.close_now()` when somebody clicks Quit. Closing the tab can kill every worker without running `end`, so save edits when they're made.

## Canvas or port

A canvas can't go to another thread in a closure. With `HtmlCanvasElement` and `OffscreenCanvas` enabled in `web-sys`, make a ticket on the page and pick it up in the body.

```rust
let offscreen = canvas.transfer_control_to_offscreen()?;
let ticket = aktor_ticket(offscreen).er_report()?;
let (mut frames, newest) = aktor_slot::<Frame>();

let painter = aktor_thread_async(
    &app,
    AktorThreadAsyncSetup {
        name: "painter".into(),
        kind: AktorThreadAsyncKind::Browser,
        life: AktorLife::UntilDropped,
        at_stop: AktorAtStop::CanBeCut,
    },
    async move |_| -> ErResult<(), PaintErr> {
        let canvas = ticket.take().await.er(())?;

        paint_loop(canvas, newest).await;
        Ok(())
    },
    |went| went,
);
```

Keep `painter` in your window. Waiting for the result won't keep it running.

```rust
let painted = painter.result();
wasm_bindgen_futures::spawn_local(async move {
    if let Some(report) = painted.await.report() {
        show_error(report);
    }
});
```

Make a new canvas when you start the painter again, the old one is gone with its thread.

Tickets work for everything the browser can transfer, also in the `start` of an actor. Don't take one in an `aktor_thread`, that one can't wait for the page.

Several things that belong together share one, `aktor_ticket((offscreen, stream, port))`.

For an actor that's running already, pass the ticket in a call.

```rust
#[aktor]
async fn set_microphone(phone: &mut Phone, stream: AktorTicket<ReadableStream>) -> ErResult<(), PhoneErr> {
    phone.microphone = stream.take().await.er(())?;
    Ok(())
}

set_microphone(&phone, aktor_ticket(stream).er(())?).await.er(())?;
```

The track stays on the page. Call `track.stop()` there when you're done or the microphone stays on.

## Drawing

Every ticket asks the page first, so the decoder sends pictures through the slot with `frames.send(frame)`.

In `paint_loop` we draw inside the animation callback. If you `.await` the frame and draw afterwards, Chromium can show it a whole refresh late. It ends when the painter gets stopped.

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

```rust
aktor_task(
    &app,
    AktorTaskSetup {
        name: "download".into(),
        // Your app opens up to 4 workers for all of its tasks. More of them only start slower.
        kind: AktorTaskKind::BrowserShared { workers: 4 },
        life: AktorLife::UntilDone,
        at_stop: AktorAtStop::CanBeCut,
    },
    // It stays on one worker, so it can hold the JS objects it made.
    async move |_| fetch_film(url).await,
    move |went| sender.send(went),
);
```

Don't decode in one, that holds up every other task on its worker. Give that an `aktor_thread`.

## On the thread you're on

```rust
aktor_task_local(
    &app,
    AktorTaskLocalSetup {
        name: "socket".into(),
        kind: AktorTaskLocalKind::Browser,
        life: AktorLife::UntilDone,
        at_stop: AktorAtStop::CanBeCut,
    },
    // The socket is a JS object of the page.
    async move |_| read_messages(socket).await,
    // Runs on this thread too, so on the page you have the `document`.
    |went| if let Some(report) = went.report() {
        show_error(report);
    },
);
```

## Workers get used again

Reset your thread locals when a body starts. It often gets a worker that ran another one before, and everything that one left in them is still there.

Don't leave something running with `spawn_local`. Nobody waits for it, and its worker takes nothing new until it's done.

Only the page can open a worker, so a new thread waits while the page is busy.

## Crashes

Build with [`panic=unwind`](https://github.com/Viterkim/aktor/blob/main/integrations/threads/README.md#catching-panics) and a panic only ends the thread or task it was in, like on desktop. With `panic=abort` it takes the whole worker, with every shared task on it. Running out of memory, a stack overflow and `unreachable` always do.

You get your `end` with `Crashed` either way, and you can start the thread or task again. When the whole worker crashes, `end` runs on the page. A mutex the worker had locked stays locked, and then only a reload helps.

## Audio in the browser

In an `AudioWorklet` you can keep playing sound while the page is busy. You can play samples straight from a worker's ring buffer.

Create or resume the `AudioContext` in the click handler for Play or the browser can keep it silent.

```rust
let room = AktorBell::new();
let (writer, mut samples) = aktor_samples(2_400, 2, &room);
let decoder = start_decoder(writer, room);

let player = aktor_browser_audio_worklet(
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
    |went| if let Some(report) = went.report() {
        show_error(report);
    },
).await.er_report()?;

player.node.connect_with_audio_node(&context.destination())?;
```

Keep both while you play. A crashed decoder leaves you with silence, so check its own `end` too. Dropping `player` stops just that player. Use `player.close_now().await` to wait for it to disconnect. Closing the context stops all its players.

When the whole audio thread crashes you need a new `AudioContext` to play again.

The first closure gets the sample rate and gives back the callback. That one gets interleaved samples (left, right, left, right) and the context's frame number for the first frame in the block. With nothing connected the input is empty. The output starts at zero so the rest is silent when you run out of samples.

The callback has to be `Send` because it's dropped on the page. You have about 3 ms for 128 frames at 48 kHz. Never wait, allocate, free memory or take a lock in the callback.

### How much to queue

`aktor_samples` works natively too. In an `aktor_thread` you can wait before the first push. The bell has rung already because there's room.

```rust
fn play_song(mut writer: AktorSampleWriter, mut room: AktorBell, mut rest: &[f32]) {
    while !rest.is_empty() && room.wait() && !writer.is_finished() {
        rest = writer.push(rest);
    }
}
```

`push` gives you back the slice that didn't fit. A partial stereo frame stays in the buffer until you push the other channel.

Filling those 2,400 frames adds 50 ms of delay at 48 kHz. For a call, queue at least one device request and a little more if you see `block.missing` while there's sound to play. Both `queued()` and `block.missing` count frames, even in stereo.

An empty read won't wake the decoder. Give the packet sender a `room.ringer()` and call `ring()` after queuing a packet.

When you change speakers, call `writer.clear()` and throw away the unsent samples in `rest` too. A block already being copied can finish. You get `block.cut` on the next one so you can fade.

For a mic you can put the writer in the callback and wait on the bell in the encoder.

### Settings and meters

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

You get the same settings on every block until someone sends new ones. The old ones go back to the writer to be dropped.

The meter can be an ordinary slot because an old `f32` has nothing to free. On the page you wait for `meter.next().await`.

## Links

[Good and bad](https://github.com/Viterkim/aktor/blob/main/aktor/docs/good-and-bad.md)

[The same SQLite query with tokio-rusqlite and Aktor](https://github.com/Viterkim/aktor/blob/main/aktor/docs/compare-libs.md)

[Remote services](https://github.com/Viterkim/aktor/blob/main/aktor-remote/README.md)

[Performance](https://github.com/Viterkim/aktor/blob/main/aktor/docs/performance.md)

[Changelog](https://github.com/Viterkim/aktor/blob/main/changelog.md)
