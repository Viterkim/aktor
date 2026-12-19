use crate::browser::{clock, result_channel};
use aktor::*;
use core::{
    arch::wasm32,
    pin::pin,
    sync::atomic::{
        AtomicU32, AtomicUsize,
        Ordering::{Acquire, Release, SeqCst},
    },
    time::Duration,
};
use er::*;
use futures_util::future::{Either, select};
use gloo_timers::future::TimeoutFuture;
use js_sys::Date;
use std::sync::Arc;
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use web_sys::{AudioContext, AudioWorkletNode, MessageChannel, MessagePort};

#[wasm_bindgen(inline_js = r#"
export function merge(player, listener) {
    const split = player.context.createChannelSplitter(2);
    const merger = player.context.createChannelMerger();
    player.connect(split);
    split.connect(merger, 0, 0);
    split.connect(merger, 1, 2);
    merger.connect(listener);
}

export function sendCanvas(port) {
    const canvas = new OffscreenCanvas(2, 2);
    port.postMessage(canvas, [canvas]);
}

export function receiveCanvas(port) {
    return new Promise((resolve, reject) => {
        port.onmessageerror = () => reject(new Error('could not read the canvas'));
        port.onmessage = ({ data: canvas }) => {
            port.close();
            resolve(canvas);
        };
    });
}

let frameTime;

export function trackFrames() {
    const request = self.requestAnimationFrame.bind(self);
    self.requestAnimationFrame = draw => request(time => {
        frameTime = time;
        try {
            draw(time);
        } finally {
            frameTime = undefined;
        }
    });
}

export function paint(canvas, time) {
    if (frameTime !== time) throw new Error('paint missed its animation frame');

    const ctx = canvas.getContext('2d');
    ctx.fillStyle = '#ff0000';
    ctx.fillRect(0, 0, 1, 1);
    if (ctx.getImageData(0, 0, 1, 1).data[0] !== 255) {
        throw new Error('the painted pixel is missing');
    }
}
"#)]
extern "C" {
    #[wasm_bindgen(catch)]
    fn merge(player: &AudioWorkletNode, listener: &AudioWorkletNode) -> Result<(), JsValue>;

    #[wasm_bindgen(catch, js_name = sendCanvas)]
    fn send_canvas(port: &MessagePort) -> Result<(), JsValue>;

    #[wasm_bindgen(js_name = receiveCanvas)]
    fn receive_canvas(port: &MessagePort) -> js_sys::Promise;

    #[wasm_bindgen(js_name = trackFrames)]
    fn track_frames();

    fn paint(canvas: &JsValue, time: f64);
}

// About a third of a second. Playing through the stall requires several refills.
const CAPACITY: usize = 16_320;

#[derive(Default)]
struct Heard {
    gaps: AtomicUsize,
    frames: AtomicUsize,
    quiet_blocks: AtomicUsize,
    longest_pause_ms: AtomicU32,
}

#[wasm_bindgen]
pub async fn audio(context: AudioContext) -> Result<String, JsValue> {
    Ok(play(&context).await.er_report()?)
}

pub async fn panic_report() -> Result<(), JsValue> {
    let context = AudioContext::new()?;
    JsFuture::from(context.resume()?).await?;

    let (mut crash, mut trap) = aktor_slot();
    let (on_result, failed) = result_channel();
    let player = aktor_browser_audio_worklet(AktorBrowserAudioWorklet {
        name: "broken player".into(),
        context: &context,
        input_channels: 0,
        output_channels: 1,
        start: move |_| {
            move |_: &[f32], _: &mut [f32], _| {
                if trap.take().is_some() {
                    panic!("sample callback panicked");
                }
            }
        },
        on_result,
    })
    .await
    .er_report()?;
    player
        .node
        .connect_with_audio_node(&context.destination())?;

    crash.send(());
    let result = failed.await;

    // The context rejects close() with the same trap.
    let closed = JsFuture::from(context.close()?).await;

    match result {
        Ok(Err((_, report)))
            if report.contains("sample callback panicked") && report.contains("audio.rs:") =>
        {
            Ok(())
        }
        other => Err(format!("lost audio panic in {other:?}, close returned {closed:?}").into()),
    }
}

#[derive(Er)]
struct AudioErr {
    msg: &'static str,
    #[er(default)]
    detail: Option<String>,
}
async fn play(context: &AudioContext) -> ErResult<String, AudioErr> {
    let room = AktorBell::new();
    let (writer, mut reader) = aktor_samples(CAPACITY, 2, &room);
    let (mut crash, trap) = aktor_slot_with(&room);
    let (ready, filled) = oneshot::channel();
    let (on_result, produced) = result_channel();
    let _producer = aktor_browser_thread(AktorBrowserThread {
        name: "tone".into(),
        hand_over: (),
        body: AktorThreadBody::Blocking(move |_, _| produce(writer, room, trap, ready)),
        on_result,
    })
    .er("start producer")?;
    filled.await.er("fill ring")?;

    let heard = Arc::new(Heard::default());
    let playback = heard.clone();
    let (on_result, played) = result_channel();
    let player = aktor_browser_audio_worklet(AktorBrowserAudioWorklet {
        name: "play".into(),
        context,
        input_channels: 0,
        output_channels: 2,
        start: move |_| {
            let mut next = None;

            move |_: &[f32], output: &mut [f32], frame: u64| {
                let read = reader.read(output);
                if read.missing != 0 || next.is_some_and(|expected| frame != expected) {
                    playback.gaps.fetch_add(1, Release);
                }

                next = Some(frame + (output.len() / 2) as u64);
            }
        },
        on_result,
    })
    .await
    .er("start playback")?;

    if crate::STARTS.load(SeqCst) != 1 {
        er_bail!("audio or producer ran main again");
    }

    // Listen after Web Audio has copied the samples out of Wasm.
    let meter = heard.clone();
    let (mut volume, mut newest) = aktor_audio_settings::<Vec<f32>>();
    let (mut levels, mut level) = aktor_slot::<f32>();
    volume.send(vec![0.0, 0.0, 0.5, 0.0]);

    let (on_result, listened) = result_channel();
    let listener = aktor_browser_audio_worklet(AktorBrowserAudioWorklet {
        name: "listen".into(),
        context,
        input_channels: 4,
        output_channels: 1,
        start: move |_| {
            let mut last = Date::now();

            move |input: &[f32], output: &mut [f32], _| {
                if input.is_empty() {
                    return;
                }

                let now = Date::now();
                meter
                    .longest_pause_ms
                    .fetch_max((now - last) as u32, Release);
                last = now;

                let Some(gains) = newest.borrow() else {
                    return;
                };

                for (out, frame) in output.iter_mut().zip(input.as_chunks::<4>().0) {
                    *out = frame
                        .iter()
                        .zip(gains)
                        .map(|(sample, gain)| sample * gain)
                        .sum();
                }

                let peak = output
                    .iter()
                    .fold(0.0_f32, |peak, sample| peak.max(sample.abs()));
                levels.send(peak);

                if peak == 0.0 {
                    meter.quiet_blocks.fetch_add(1, Release);
                } else {
                    meter.frames.fetch_add(output.len(), Release);
                }
            }
        },
        on_result,
    })
    .await
    .er("start listener")?;

    let mut recorded = AktorBell::new();
    let (mut mic, mut recording) = aktor_samples(1, 2, &recorded);

    // Switch sources with a full ring. The old stereo signal mustn't reach the mic.
    let _ = mic.push(&[1.0, -1.0]);
    mic.clear();
    let _ = recorded.next_for(Duration::ZERO).await;

    let (on_result, monitored) = result_channel();
    let monitor = aktor_browser_audio_worklet(AktorBrowserAudioWorklet {
        name: "mono mic".into(),
        context,
        input_channels: 2,
        output_channels: 1,
        start: move |_| {
            let mut captured = false;

            move |input: &[f32], output: &mut [f32], _| {
                if input.is_empty() {
                    return;
                }

                // Split a stereo frame across two pushes, as a packet boundary can.
                if !captured && input[0] != 0.0 {
                    captured =
                        mic.push(&input[..1]).is_empty() && mic.push(&input[1..2]).is_empty();
                }

                for (out, frame) in output.iter_mut().zip(input.as_chunks::<2>().0) {
                    *out = frame[1];
                }
            }
        },
        on_result,
    })
    .await
    .er("start mic monitor")?;

    // A speakers downmix would put channel 2 in the first two channels.
    merge(&player.node, &listener.node).er_val(|error| ("merge channels", format!("{error:?}")))?;
    listener
        .node
        .connect_with_audio_node(&monitor.node)
        .er_val(|error| ("connect mono mic", format!("{error:?}")))?;
    monitor
        .node
        .connect_with_audio_node(&context.destination())
        .er_val(|error| ("connect speakers", format!("{error:?}")))?;

    if recorded.next_for(Duration::from_secs(2)).await != AktorWait::Ready(()) {
        er_bail!("mono mic didn't ring");
    }

    let mut frame = [0.0; 2];
    let read = recording.read(&mut frame);
    if !read.cut || read.frames != 1 || frame[0] != frame[1] {
        er_bail!("mono mic didn't deliver a stereo frame after the cut");
    }

    let result = check(
        produced,
        &mut crash,
        &heard,
        &mut volume,
        &mut level,
        context.sample_rate(),
    )
    .await;

    player.close_now();
    let closed = close(context).await;
    let (result, (), (), (), ()) = er_all!(
        "audio and cleanup",
        [
            result,
            closed,
            played.await.er_flat(),
            listened.await.er_flat(),
            monitored.await.er_flat(),
        ]
    )?;
    if !volume.is_finished() {
        er_bail!("closing the context left the listener holding its volume slot");
    }

    Ok(result)
}

async fn close(context: &AudioContext) -> ErResult<(), AudioErr> {
    let closing = context
        .close()
        .er_val(|error| ("close audio context", format!("{error:?}")))?;
    JsFuture::from(closing)
        .await
        .er_val(|error| ("close audio context", format!("{error:?}")))?;

    Ok(())
}

fn produce(
    mut writer: AktorSampleWriter,
    mut room: AktorBell,
    mut trap: AktorNewest<()>,
    ready: oneshot::Sender<()>,
) {
    let mut tone = [0.01; 256];
    tone[128..].fill(-0.01);
    let mut rest = &tone[..];
    let mut ready = Some(ready);

    while room.wait() && !writer.is_finished() {
        if trap.take().is_some() {
            wasm32::unreachable();
        }

        rest = writer.push(rest);
        while rest.is_empty() {
            rest = writer.push(&tone);
        }

        if let Some(ready) = ready.take()
            && ready.send(()).is_err()
        {
            return;
        }
    }
}

async fn check(
    produced: oneshot::Receiver<Result<(), (AktorThreadError, String)>>,
    crash: &mut AktorSlot<()>,
    heard: &Heard,
    volume: &mut AktorSlot<Vec<f32>>,
    level: &mut AktorNewest<f32>,
    sample_rate: f32,
) -> ErResult<String, AudioErr> {
    let channel =
        MessageChannel::new().er_val(|error| ("message channel", format!("{error:?}")))?;
    let (ready, listening) = oneshot::channel();
    let mut drawing = AktorBell::new();
    let drawn = drawing.ringer();
    let (on_result, painted) = result_channel();
    let painter = aktor_browser_thread(AktorBrowserThread {
        name: "paint late canvas".into(),
        hand_over: (channel.port2(),),
        body: AktorThreadBody::EventLoop(async move |(port,), stop| -> ErResult<(), AudioErr> {
            let received = JsFuture::from(receive_canvas(&port));
            ready.send(()).er_val(|_| "page stopped")?;

            let Either::Left((canvas, _)) = select(received, pin!(stop.stopped())).await else {
                return Ok(());
            };
            let canvas = canvas.er_val(|error| ("receive canvas", format!("{error:?}")))?;

            track_frames();
            let mut previous = None;
            aktor_browser_frames(move |time| {
                paint(&canvas, time);

                if previous.replace(time).is_some_and(|last| time > last) {
                    drawn.ring();
                }
            })
            .await;

            if !stop.is_stopping() {
                er_bail!("paint loop ended before stop");
            }

            Ok(())
        }),
        on_result,
    })
    .er("start painter")?;
    listening.await.er("painter never started")?;
    until("hear tone", || heard.frames.load(Acquire) >= 1024).await?;

    volume.send(vec![0.0, 0.0, 1.0, 0.0]);
    until("change volume", || level.take() == Some(0.01)).await?;
    if level.next_for(Duration::from_secs(2)).await != AktorWait::Ready(0.01) {
        er_bail!("page didn't hear the audio meter");
    }

    heard.longest_pause_ms.store(0, Release);
    let before = heard.frames.load(Acquire);
    let gaps = heard.gaps.load(Acquire);
    let quiet = heard.quiet_blocks.load(Acquire);
    let start = clock();
    while clock() < start + 1000.0 {
        core::hint::spin_loop();
    }

    let elapsed = clock() - start;
    let played = heard.frames.load(Acquire) - before;
    let played_ms = played as f64 * 1000.0 / f64::from(sample_rate);
    let pause = heard.longest_pause_ms.load(Acquire);
    let empty = heard.gaps.load(Acquire) - gaps;
    let silent = heard.quiet_blocks.load(Acquire) - quiet;

    // The device requests blocks in batches. A long pause can hide in the total if it catches up.
    if elapsed - played_ms > 50.0 || pause > 50 || empty != 0 || silent != 0 {
        er_bail!((
            "audio during page stall",
            format!(
                "{played_ms:.1} of {elapsed:.1} ms, {pause} ms pause, {empty} empty, {silent} silent"
            )
        ));
    }

    send_canvas(&channel.port1()).er_val(|error| ("send canvas", format!("{error:?}")))?;
    let advanced = drawing.next_for(Duration::from_secs(2)).await;

    painter.close_now();
    painted.await.er_flat().er("painter")?;
    if advanced != AktorWait::Ready(()) {
        er_bail!("expected two animation frames with increasing timestamps");
    }

    crash.send(());
    match produced.await.er("lost producer result")? {
        Err((AktorThreadError::Failed, _)) => {}
        other => er_bail!("producer didn't trap", other),
    }

    let gaps = heard.gaps.load(Acquire);
    let quiet = heard.quiet_blocks.load(Acquire);
    until("silence after producer trap", || {
        heard.gaps.load(Acquire) >= gaps + 32 && heard.quiet_blocks.load(Acquire) >= quiet + 32
    })
    .await?;

    if level.take() != Some(0.0) {
        er_bail!("audio meter didn't report silence");
    }

    Ok(format!(
        "{played} frames during a one second page stall, longest pause {pause} ms, {empty} empty blocks, canvas painted, 32 silent blocks after producer trap"
    ))
}

async fn until(msg: &'static str, mut ready: impl FnMut() -> bool) -> ErResult<(), AudioErr> {
    let deadline = clock() + 5000.0;
    while !ready() {
        if clock() >= deadline {
            er_bail!(msg);
        }

        TimeoutFuture::new(5).await;
    }
    Ok(())
}
