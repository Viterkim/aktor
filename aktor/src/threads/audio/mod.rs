mod impls;
mod runtime;

use super::{
    AktorThreadClosed, NEXT, OpenErr, Sleeper, TEMP_STACK, browser_program, install_panic_hook,
    runtime::audio_program,
};
use crate::{js::JsData, lock};
use core::{cell::RefCell, sync::atomic::Ordering};
use crossbeam_utils::atomic::AtomicCell;
use er::*;
use std::{collections::BTreeMap, sync::Arc};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::{AudioContext, AudioWorkletNode};

pub struct AktorBrowserAudioWorklet<'a, Start, F>
where
    F: FnOnce(Result<(), (AktorAudioWorkletError, String)>),
{
    pub name: String,
    pub context: &'a AudioContext,
    pub input_channels: u32,
    pub output_channels: u32,
    pub start: Start,
    /// You get one callback on the page, even after `close_now()` or dropping the owner.
    /// An `Err` from `aktor_browser_audio_worklet` means no callback.
    /// Don't keep the owner alive through this closure or the player may never stop.
    pub on_result: F,
}

#[must_use = "dropping the owner stops the audio worklet"]
pub struct AktorAudioWorkletOwner {
    pub node: AudioWorkletNode,
    control: runtime::AudioControl,
}

type Start = Box<dyn FnOnce(u32, f32, usize) -> Playing + Send>;
type Process = Box<dyn FnMut(&[f32], &mut [f32], u64) + Send>;
type Retired = AtomicCell<Option<Box<Processor>>>;

const _: () = assert!(Retired::is_lock_free());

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
struct ProcessorErr {
    exception: JsData,
}

fn processor_errors(errors: JsValue) -> Vec<ProcessorErr> {
    match errors.dyn_into::<js_sys::Array>() {
        Ok(errors) => errors.iter().map(ProcessorErr::new).collect(),
        Err(error) => vec![ProcessorErr::new(error)],
    }
}

#[derive(Clone, Er)]
pub struct AktorAudioWorkletError {
    pub name: String,
    pub program: String,
}
pub async fn aktor_browser_audio_worklet<S, P, F>(
    setup: AktorBrowserAudioWorklet<'_, S, F>,
) -> Result<AktorAudioWorkletOwner, (AktorAudioWorkletError, String)>
where
    S: FnOnce(f32) -> P + Send + 'static,
    P: FnMut(&[f32], &mut [f32], u64) + Send + 'static,
    F: FnOnce(Result<(), (AktorAudioWorkletError, String)>) + 'static,
{
    let AktorBrowserAudioWorklet {
        name,
        context,
        input_channels,
        output_channels,
        start,
        on_result,
    } = setup;

    install_panic_hook();
    let error = AktorAudioWorkletError {
        name,
        program: browser_program(),
    };
    let ready = runtime::register(
        context,
        audio_program(&error.program),
        wasm_bindgen::module(),
        wasm_bindgen::memory(),
        wasm_bindgen::exports(),
        TEMP_STACK.as_ptr() as u32,
    );
    let registration = match JsFuture::from(ready).await {
        Ok(registration) => registration,
        Err(exception) => er_bail!(error, OpenErr::new(exception)),
    };

    let retired = Arc::new(Retired::new(None));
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
    control.set_release(Closure::once_into_js(move || drop(retired)));

    // Cancelling this await must stop a processor that already picked up its closure.
    let handle = AktorAudioWorkletOwner {
        node: control.node(),
        control,
    };
    if let Err(errors) = JsFuture::from(handle.control.ready()).await {
        er_bail!(error, processor_errors(errors));
    }

    let done = JsFuture::from(handle.control.done());
    let control = handle.control.clone();
    spawn_local(async move {
        let result = match done.await {
            Ok(value) if value.is_undefined() => Ok(()),
            Ok(errors) | Err(errors) => Err(error.er_add(processor_errors(errors)).er_split()),
        };

        // Promise reactions run after this turn, even if on_result traps.
        control.observed();
        drop(control);
        on_result(result);
    });

    Ok(handle)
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
