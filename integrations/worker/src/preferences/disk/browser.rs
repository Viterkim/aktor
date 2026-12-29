use crate::preferences::OpenError;
use er::*;
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_vfs::sahpool::{OpfsSAHError, OpfsSAHPoolCfg, OpfsSAHPoolUtil, install};
use wasm_bindgen::{JsCast, JsValue};

pub struct Disk {
    pub pool: OpfsSAHPoolUtil,
}
impl Disk {
    pub async fn open() -> ErResult<Self, OpenError> {
        let pool = install::<WasmOsCallback>(&OpfsSAHPoolCfg::default(), true)
            .await
            .er_with(|error| match error {
                OpfsSAHError::Opfs { value, .. } if is_locked(value) => OpenError::Busy,
                _ => OpenError::failed("open the browser's files"),
            })?;

        Ok(Self { pool })
    }

    pub fn pause(self) -> Result<(), OpfsSAHError> {
        self.pool.pause()
    }
}

fn is_locked(thrown: &JsValue) -> bool {
    thrown
        .dyn_ref::<js_sys::Error>()
        .is_some_and(|error| error.name() == "NoModificationAllowedError")
}
