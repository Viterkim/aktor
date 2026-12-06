use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = "export function log_error(message) { console.error(message); }")]
extern "C" {
    pub fn log_error(message: &str);
}

#[wasm_bindgen(start)]
pub fn install_hook() {
    std::panic::set_hook(Box::new(|info| log_error(&info.to_string())));
}
