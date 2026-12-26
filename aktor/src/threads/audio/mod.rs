mod impls;
mod runtime;

use super::{
    BUILD, NEXT, Sleeper, WITH_JS, browser_program,
    runtime::{audio_program, needs_isolation, needs_shared_memory},
};
use crate::{
    AktorHow, AktorWent,
    js::JsData,
    lock,
    panic::caught,
    report::{Verdict, tell_open},
    stopping::{SendCallback, StopFlag},
    waker::at_hand,
};
use alloc::rc::Rc;
use core::{
    any::TypeId,
    cell::{Cell, RefCell},
    sync::atomic::Ordering,
};
use er::*;
use std::{collections::BTreeMap, panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::oneshot;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::{AudioContext, AudioWorkletNode};

/// For [`aktor_browser_audio_worklet`], sound that goes on while the page is busy.
#[derive(Debug)]
pub struct AktorBrowserAudioWorkletSetup<'a> {
    pub name: String,
    pub context: &'a AudioContext,
    pub input_channels: u32,
    pub output_channels: u32,
}

/// The playing worklet. Dropping this stops it.
#[must_use = "dropping it stops the audio worklet"]
pub struct AktorAudioWorkletHandle<Left = ()> {
    pub node: AudioWorkletNode,
    control: runtime::AudioControl,
    heard: Rc<Heard<Left>>,
}

struct Heard<Left> {
    over: StopFlag<SendCallback>,
    left: RefCell<Option<Left>>,
    unheard: RefCell<Option<(Verdict, String)>>,
    taken: Cell<bool>,
    waited: Cell<bool>,
}

struct Reply<Left> {
    heard: Rc<Heard<Left>>,
    done: bool,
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

/// It didn't start, and then its `end` never runs.
#[derive(Clone, Er)]
pub struct AktorAudioWorkletError {
    pub name: String,
    pub program: String,
}
/// Plays sound on the browser's audio thread.
///
/// `start` runs there with the sample rate and returns the callback, which gets the input, the output and the
/// context's frame number for the first frame in the block. `end` runs once on the page when that one is dropped.
/// It's `Stopped` after a normal stop and `Crashed` when something in there broke. Don't keep the handle alive
/// through `end` or the player may never stop.
///
/// An `Err` means that `start` never got to return its callback, and then `end` doesn't run. When you drop the
/// future half way it's the same, unless the callback was there already. Then `end` still hears `Stopped`.
pub async fn aktor_browser_audio_worklet<P, Left: 'static>(
    setup: AktorBrowserAudioWorkletSetup<'_>,
    start: impl FnOnce(f32) -> P + Send + 'static,
    end: impl FnOnce(AktorWent) -> Left + 'static,
) -> Result<AktorAudioWorkletHandle<Left>, (AktorAudioWorkletError, String)>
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
    let ready = runtime::register(
        context,
        audio_program(&error.program),
        wasm_bindgen::module(),
        memory,
        wasm_bindgen::exports(),
        WITH_JS.as_ptr() as u32,
        cfg!(panic = "unwind"),
    );
    let registration = match JsFuture::from(ready).await {
        Ok(registration) => registration,
        Err(exception) => er_bail!(error, OpenErr::new(exception)),
    };

    let retired = Arc::new(lock::new(None));
    let finished = retired.clone();
    let pending = Pending::new(Box::new(move |id, rate, frames| Playing {
        id,
        processor: Box::new(Processor {
            samples: vec![0.0; frames * (input_channels + output_channels) as usize],
            inputs: frames * input_channels as usize,
            process: Box::new(start(rate)),
        }),
        retired: finished,
    }));

    let control =
        runtime::AudioControl::new(registration, pending.0, input_channels, output_channels);
    let control = match control {
        Ok(control) => control,
        Err(exception) => er_bail!(error, OpenErr::new(exception)),
    };

    // The port outlives the owner, so the page still drops the callback, its rings and the
    // sample buffer after the last block.
    let retired = AssertUnwindSafe(retired);
    control.set_release(Closure::once_into_js(move || drop(retired)));

    // Cancelling this await must stop a processor that already picked up its closure.
    let handle = AktorAudioWorkletHandle {
        node: control.node(),
        control,
        heard: Rc::new(Heard {
            over: StopFlag::default(),
            left: RefCell::new(None),
            unheard: RefCell::new(None),
            taken: Cell::new(false),
            waited: Cell::new(false),
        }),
    };
    let ready = JsFuture::from(handle.control.ready());
    let done = JsFuture::from(handle.control.done());
    let heard = handle.heard.clone();
    let (tell, opened) = oneshot::channel();
    let failed = error.clone();

    // On its own, because whoever awaits us can go when the callback is already there, and its `end` still has to
    // run.
    spawn_local(async move {
        let ready = ready.await;
        let plays = ready.is_ok();
        let _ = tell.send(ready);
        if !plays {
            return;
        }

        let mut verdict = Verdict::from(AktorHow::Crashed);
        let went = match done.await {
            Ok(value) if value.is_undefined() => AktorWent::Stopped,
            Ok(errors) | Err(errors) => {
                let errors = processor_errors(errors);
                verdict = verdict_of(&errors);
                AktorWent::Crashed(error.clone().er_add(errors).er_report())
            }
        };

        let said = went.report().map(|report| (verdict, report.to_owned()));
        let ended = caught(|| {
            let left = end(went);
            heard.left.replace(Some(left));
        });
        match ended {
            // An `end` that returns `()` already got the report in `went`, and nobody asks for its `result()`.
            Ok(()) if TypeId::of::<Left>() == TypeId::of::<()>() => {}
            Ok(()) => {
                let broke = said.is_some();
                heard.unheard.replace(said);
                if broke {
                    heard.clone().unless_asked();
                }
            }
            Err(panics) => {
                let own = Verdict::panicked(&panics);
                let broke = er_new!(error, panics).er_report();
                tells(match said {
                    Some((verdict, said)) => (verdict, format!("{said}\n{broke}")),
                    None => (own, broke),
                });
            }
        }
        heard.over.raise(at_hand);
    });

    match opened.await {
        Ok(Ok(_)) => Ok(handle),
        Ok(Err(errors)) => er_bail!(failed, processor_errors(errors)),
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

fn verdict_of(errors: &[ProcessorErr]) -> Verdict {
    match errors.first() {
        Some(first) => (&first.exception).into(),
        None => AktorHow::Crashed.into(),
    }
}

fn tells(said: (Verdict, String)) {
    tell_open("audio worklet".into(), crate::AktorWhat::Thread, None, said);
}
