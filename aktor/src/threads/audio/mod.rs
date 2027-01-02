mod impls;
mod runtime;

use super::{
    BUILD, Sleeper, WITH_JS, browser_program,
    impls::next_id,
    runtime::{audio_program, needs_isolation, needs_shared_memory},
};
use crate::{
    AktorHow, AktorReturn, AktorToApp, AktorWent,
    js::JsData,
    lock,
    panic::caught,
    report::{Verdict, report_to_open_app},
    stopping::{SendCallback, StopFlag},
    waker::report_waker_panic,
};
use alloc::rc::Rc;
use core::cell::{Cell, RefCell};
use er::*;
use std::{collections::BTreeMap, panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::{AudioContext, AudioWorkletNode};

#[derive(Debug)]
pub struct AktorBrowserAudioWorkletSetup<'a> {
    pub name: String,
    pub context: &'a AudioContext,
    pub input_channels: u32,
    pub output_channels: u32,
}

/// Dropping the handle stops the audio worklet.
#[must_use = "dropping the handle stops the audio worklet"]
pub struct AktorAudioWorkletHandle {
    pub node: AudioWorkletNode,
    control: runtime::AudioControl,
    finished: Rc<StopFlag<SendCallback>>,
}

#[must_use = "dropping the handle stops the audio worklet"]
#[derive(Debug)]
pub struct AktorAudioWorklet {
    pub handle: AktorAudioWorkletHandle,
    pub answer: AktorAudioWorkletAnswer,
}

/// Drop the handle to stop playback, then await the answer. A normal stop returns
/// `Err((AktorWentError::Stopped, _))`, a crash returns `Err((AktorWentError::Crashed, report))`.
pub struct AktorAudioWorkletAnswer {
    finished: Rc<StopFlag<SendCallback>>,
    answer: Option<Rc<Answer>>,
    waiting: Option<usize>,
}

#[derive(Default)]
struct Answer {
    went: Cell<Option<AktorWent>>,
    unreported: Cell<Option<(String, Verdict)>>,
}

#[diagnostic::on_unimplemented(
    message = "the audio worklet's `end` callback must accept AktorWent and return AktorReturn, AktorToApp or ()"
)]
pub trait AktorAudioEnd: Sized {
    type Started;

    fn prepare(handle: AktorAudioWorkletHandle, answer: AktorAudioWorkletAnswer) -> Self::Started;
    fn into_went(self) -> Option<AktorWent>;
}

type Start = Box<dyn FnOnce(u32, f32, usize) -> Playing + Send>;
type Process = Box<dyn FnMut(&[f32], &mut [f32], u64) + Send>;
type Retired = lock::Mutex<Option<Box<Processor>>>;

struct Playing {
    id: u32,
    processor: Box<Processor>,
    retired: Arc<Retired>,
}

struct Processor {
    samples: Vec<f32>,
    inputs: usize,
    process: Process,
}

struct Pending(u32);

static STARTS: lock::Mutex<BTreeMap<u32, Start>> = lock::Mutex::new(BTreeMap::new());

thread_local! {
    static PLAYING: RefCell<Vec<Playing>> = const { RefCell::new(Vec::new()) };
}

#[derive(Er)]
struct OpenErr {
    exception: JsData,
}

#[derive(Er)]
struct ProcessorErr {
    exception: JsData,
}
fn processor_errors(errors: JsValue) -> Vec<ProcessorErr> {
    match errors.dyn_into::<js_sys::Array>() {
        Ok(errors) => errors.iter().map(ProcessorErr::new).collect(),
        Err(error) => vec![ProcessorErr::new(error)],
    }
}

/// The worklet failed to start, so `end` won't run.
#[derive(Clone, Er)]
pub struct AktorAudioWorkletError {
    pub name: String,
    pub program: String,
}
/// Start an audio worklet. On the audio thread, `start` receives the sample rate
/// and returns a callback for each block of interleaved samples. The callback receives
/// the input, the output and the first frame's number in the audio context.
///
/// `end` runs once on the page with `Stopped` or `Crashed` after Aktor drops the callback.
/// If the worklet traps, Aktor can't drop the callback. The page runs `end` with `Crashed`.
/// Don't keep the handle alive in `end` or playback may never stop.
///
/// Pass [`AktorReturn`] for a [`handle` and an `answer`](AktorAudioWorklet), [`AktorToApp`] to report failures to
/// an open app, or your own function accepting [`AktorWent`].
///
/// A startup error skips `end`. Dropping the startup future requests a stop.
/// If the worklet reports that it started, `end` runs as usual.
pub async fn aktor_browser_audio_worklet<P, F: AktorAudioEnd + 'static>(
    setup: AktorBrowserAudioWorkletSetup<'_>,
    start: impl FnOnce(f32) -> P + Send + 'static,
    end: impl FnOnce(AktorWent) -> F + 'static,
) -> Result<F::Started, (AktorAudioWorkletError, String)>
where
    P: FnMut(&[f32], &mut [f32], u64) + Send + 'static,
{
    let AktorBrowserAudioWorkletSetup {
        name,
        context,
        input_channels,
        output_channels,
    } = setup;

    crate::panic::listen();
    let error = AktorAudioWorkletError {
        name,
        program: browser_program(),
    };
    let memory = wasm_bindgen::memory();
    let allowed = needs_shared_memory("Audio worklets", &memory, BUILD)
        .and_then(|()| needs_isolation("Audio worklets"));
    if let Err(exception) = allowed {
        er_bail!(error, OpenErr::new(exception));
    }

    let registration = runtime::register(
        context,
        audio_program(&error.program),
        wasm_bindgen::module(),
        memory,
        wasm_bindgen::exports(),
        WITH_JS.as_ptr() as u32,
        cfg!(panic = "unwind"),
    );
    let registration = match JsFuture::from(registration).await {
        Ok(registration) => registration,
        Err(exception) => er_bail!(error, OpenErr::new(exception)),
    };

    let retired = Arc::new(lock::new(None));
    let retired_processor = retired.clone();
    let pending = Pending::new(Box::new(move |id, rate, frames| Playing {
        id,
        processor: Box::new(Processor {
            samples: vec![0.0; frames * (input_channels + output_channels) as usize],
            inputs: frames * input_channels as usize,
            process: Box::new(start(rate)),
        }),
        retired: retired_processor,
    }));

    let control =
        runtime::AudioControl::new(registration, pending.0, input_channels, output_channels);
    let control = match control {
        Ok(control) => control,
        Err(exception) => er_bail!(error, OpenErr::new(exception)),
    };

    let retired = AssertUnwindSafe(retired);
    control.set_release(Closure::once_into_js(move || drop(retired)));

    // Create the handle before the await so cancellation drops it and stops the processor.
    let finished = Rc::new(StopFlag::default());
    let handle = AktorAudioWorkletHandle {
        node: control.node(),
        control,
        finished: finished.clone(),
    };
    let ready = JsFuture::from(handle.control.ready());
    let done = JsFuture::from(handle.control.done());

    let answer = Rc::new(Answer::default());
    let reading = AktorAudioWorkletAnswer {
        finished: finished.clone(),
        answer: Some(answer.clone()),
        waiting: None,
    };
    let started = F::prepare(handle, reading);
    let (notify_ready, opened) = oneshot::channel();
    let start_error = error.clone();

    // Run `end` in a separate task so cancelling startup can't cancel `end`.
    spawn_local(async move {
        let ready = ready.await;
        let playing = ready.is_ok();
        let _ = notify_ready.send(ready);
        if !playing {
            return;
        }

        let mut verdict = Verdict::from(AktorHow::Crashed);
        let went = match done.await {
            Ok(value) if value.is_undefined() => AktorWent::Stopped,
            Ok(errors) | Err(errors) => {
                let errors = processor_errors(errors);
                if let Some(first) = errors.first() {
                    verdict = (&first.exception).into();
                }
                AktorWent::Crashed(error.clone().er_add(errors).er_report().into())
            }
        };

        let processor_report = went.report().map(str::to_owned);
        match caught(|| answer.went.set(end(went).into_went())) {
            Ok(()) => {
                answer.unreported.set(Some((error.name, verdict)));
            }
            Err(panics) => {
                let end_verdict = Verdict::panicked(&panics);
                let name = error.name.clone();
                let end_report = er_new!(error, panics).er_report();
                let (how, report) = match processor_report {
                    Some(report) => (verdict, format!("{report}\n{end_report}")),
                    None => (end_verdict, end_report),
                };

                answer
                    .went
                    .set(Some(AktorWent::Crashed(report.clone().into())));
                report_to_open_app(name, crate::AktorWhat::Thread, None, (how, report));
            }
        }

        drop(answer);
        finished.raise(report_waker_panic);
    });

    match opened.await {
        Ok(Ok(_)) => Ok(started),
        Ok(Err(errors)) => er_bail!(start_error, processor_errors(errors)),
        Err(_) => crate::message::consumed(),
    }
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_audio_start(id: u32, rate: f32, frames: usize) -> Result<u32, JsValue> {
    Sleeper::prepare();
    let start = match STARTS.try_guard() {
        Some(mut starts) => starts.remove(&id),
        None => return Ok(0),
    };
    let start = start.ok_or_else(|| JsValue::from_str("audio worklet start cancelled"))?;
    let mut playing = start(id, rate, frames);
    let address = playing.processor.samples.as_mut_ptr() as u32;

    PLAYING.with_borrow_mut(|players| players.push(playing));
    Ok(address)
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_audio_process(id: u32, connected: bool, frame: f64) {
    PLAYING.with_borrow_mut(|players| {
        if let Some(player) = players.iter_mut().find(|player| player.id == id) {
            let processor = &mut player.processor;
            let (input, output) = processor.samples.split_at_mut(processor.inputs);
            output.fill(0.0);
            (processor.process)(if connected { input } else { &[] }, output, frame as u64);
        }
    });
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_audio_stop(id: u32) {
    PLAYING.with_borrow_mut(|players| {
        if let Some(index) = players.iter().position(|player| player.id == id) {
            players.swap_remove(index).retire();
        }
    });
}

#[wasm_bindgen]
#[doc(hidden)]
pub fn __aktor_audio_close() {
    for player in PLAYING.take() {
        player.retire();
    }
}
