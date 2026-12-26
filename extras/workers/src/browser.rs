use super::*;

impl AktorWebWorkerContract for Echo {
    type Config = ();
    type Start = AktorWebWorkerStart::Ready;
}

#[gloo_worker::oneshot::oneshot(Gloo)]
pub async fn gloo(value: Payload) -> Payload {
    value
}

#[yew_agent::oneshot::oneshot(Yew)]
pub async fn yew(value: Payload) -> Payload {
    value
}

#[cfg(feature = "worker")]
mod server {
    use super::*;
    use er::*;
    use gloo_worker::Registrable as _;
    use wasm_bindgen::prelude::*;
    use yew_agent::Registrable as _;

    #[wasm_bindgen]
    pub fn register_gloo() {
        Gloo::registrar().register();
    }

    #[wasm_bindgen]
    pub fn register_yew() {
        Yew::registrar().register();
    }

    #[wasm_bindgen]
    pub async fn serve() -> Result<(), String> {
        aktor_serve::<Echo>(AktorServe {
            start: async || Echo,
            end: (),
        })
        .await
        .er_report()
    }
}
