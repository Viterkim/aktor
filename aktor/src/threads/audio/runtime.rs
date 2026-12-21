use wasm_bindgen::prelude::*;
use web_sys::{AudioContext, AudioWorkletNode};

#[wasm_bindgen(module = "/src/threads/audio/runtime.js")]
extern "C" {
    #[derive(Clone)]
    pub type AudioControl;

    #[wasm_bindgen(js_name = registerAudio)]
    pub fn register(
        context: &AudioContext,
        program: js_sys::Promise,
        module: JsValue,
        memory: JsValue,
        leader: JsValue,
        stack_address: u32,
    ) -> js_sys::Promise;

    #[wasm_bindgen(catch, constructor)]
    pub fn new(
        registration: JsValue,
        id: u32,
        inputs: u32,
        outputs: u32,
    ) -> Result<AudioControl, JsValue>;

    #[wasm_bindgen(method, setter, js_name = release)]
    pub fn set_release(this: &AudioControl, release: JsValue);

    #[wasm_bindgen(method, getter)]
    pub fn node(this: &AudioControl) -> AudioWorkletNode;

    #[wasm_bindgen(method, getter)]
    pub fn ready(this: &AudioControl) -> js_sys::Promise;

    #[wasm_bindgen(method)]
    pub fn stop(this: &AudioControl);

    #[wasm_bindgen(method, getter)]
    pub fn done(this: &AudioControl) -> js_sys::Promise;

    #[wasm_bindgen(method, getter)]
    pub fn closed(this: &AudioControl) -> js_sys::Promise;

    #[wasm_bindgen(method)]
    pub fn observed(this: &AudioControl);
}
