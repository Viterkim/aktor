//! One supervisor thread for the whole process, groups mostly just wait.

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
    static SHARED: std::sync::Mutex<Option<tokio::runtime::Handle>> = std::sync::Mutex::new(None);

    let mut shared = SHARED.lock().unwrap_or_else(|error| error.into_inner());

    if let Some(handle) = &*shared {
        return Ok(handle.clone());
    }

    let (started, ready) = std::sync::mpsc::sync_channel(1);

    std::thread::Builder::new()
        .name("aktor".into())
        .spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .er(RuntimeError::runtime)
            {
                Ok(runtime) => {
                    if started.send(Ok(runtime.handle().clone())).is_ok() {
                        runtime.block_on(core::future::pending::<()>());
                    }
                }
                Err(error) => {
                    let _ = started.send(Err(error));
                }
            }
        })
        .er(RuntimeError::thread)?;

    let started = ready.recv().er(RuntimeError::stopped)?;
    let handle = started?;

    *shared = Some(handle.clone());
    Ok(handle)
}
