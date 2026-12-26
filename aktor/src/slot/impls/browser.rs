use alloc::rc::Rc;
use tokio::sync::Notify;
use wasm_bindgen::prelude::*;

#[wasm_bindgen(inline_js = r#"
let channel;
let posted = false;

export function onTurn(wake) {
    if (!channel) {
        channel = new MessageChannel();
        channel.port1.onmessage = () => { posted = false; };
    }

    channel.port1.addEventListener('message', wake, { once: true });
    if (posted) return;

    posted = true;
    channel.port2.postMessage(null);
}

export function cancelTurn(wake) {
    channel.port1.removeEventListener('message', wake);
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = onTurn)]
    fn on_turn(wake: &Closure<dyn FnMut()>);

    #[wasm_bindgen(js_name = cancelTurn)]
    fn cancel_turn(wake: &Closure<dyn FnMut()>);
}

struct Turn(Closure<dyn FnMut()>);
impl Drop for Turn {
    fn drop(&mut self) {
        cancel_turn(&self.0);
    }
}

pub async fn yield_now() {
    let ready = Rc::new(Notify::new());
    let signal = ready.clone();
    let turn = Turn(Closure::once_assert_unwind_safe(move || {
        signal.notify_one()
    }));

    // Never use setTimeout(0) here, nested ones can cost 4 ms each and that's longer than a frame on a fast screen.
    on_turn(&turn.0);
    ready.notified().await;
}
