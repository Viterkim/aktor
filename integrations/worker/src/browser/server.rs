use super::*;
use crate::preferences::{close, open};

#[wasm_bindgen(inline_js = "
export function hold_sqlite() {
    return new Promise(resolve => {
        const gate = new BroadcastChannel('aktor-sqlite');
        gate.onmessage = () => {
            gate.close();
            resolve();
        };
        gate.postMessage('held');
    });
}
")]
extern "C" {
    pub fn hold_sqlite() -> js_sys::Promise;
}

#[aktor]
pub async fn timer(_: &Store, millis: Rc<u32>) -> u32 {
    gloo_timers::future::TimeoutFuture::new(*millis).await;

    *millis
}

#[wasm_bindgen]
pub async fn start_worker() -> Result<(), JsValue> {
    aktor_serve::<Store>(AktorServe {
        start: open,
        end: close,
    })
    .await
    .er_report()?;

    Ok(())
}
