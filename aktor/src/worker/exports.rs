use super::Registration;
use std::cell::RefCell;

std::thread_local! {
    static FOUND: RefCell<Vec<Registration>> = const { RefCell::new(Vec::new()) };
}

#[doc(hidden)]
pub fn register(registration: Registration) {
    FOUND.with_borrow_mut(|found| found.push(registration));
}

pub fn registrations() -> Vec<Registration> {
    #[cfg(aktor_browser_workers)]
    if FOUND.with_borrow(Vec::is_empty) {
        call_exports(&wasm_bindgen::exports());
    }

    FOUND.with_borrow(Clone::clone)
}

#[cfg(aktor_browser_workers)]
#[wasm_bindgen::prelude::wasm_bindgen(inline_js = "
export function call_exports(exports) {
    for (const name in exports) {
        if (name.startsWith('__aktor_register_')) exports[name]();
    }
}
")]
extern "C" {
    fn call_exports(exports: &wasm_bindgen::JsValue);
}
