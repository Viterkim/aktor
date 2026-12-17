use crate::{aktor_slot, lock::Mutex};
use er::*;

#[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
#[derive(Er)]
pub(crate) enum RuntimeError {
    Thread,
    Runtime,
    Stopped,
}

#[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
pub(crate) fn runtime() -> ErResult<tokio::runtime::Handle, RuntimeError> {
    static SHARED: Mutex<Option<tokio::runtime::Handle>> = Mutex::new(None);

    let mut shared = SHARED.lock();

    if let Some(handle) = &*shared {
        return Ok(handle.clone());
    }

    let (mut started, mut ready) = aktor_slot();

    crate::impls::spawn_thread(
        "aktor",
        Box::new(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .er(RuntimeError::runtime)
            {
                Ok(runtime) => {
                    if started.send(Ok(runtime.handle().clone())).is_none() {
                        drop(started);
                        runtime.block_on(core::future::pending::<()>());
                    }
                }
                Err(error) => {
                    let _ = started.send(Err(error));
                }
            }
        }),
    )
    .er(RuntimeError::thread)?;

    let started = ready
        .wait()
        .ok_or(std::sync::mpsc::RecvError)
        .er(RuntimeError::stopped)?;
    let handle = started?;

    *shared = Some(handle.clone());
    Ok(handle)
}
