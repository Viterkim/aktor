//! One supervisor thread for the whole process. Groups mostly wait, a thread each made a server
//! with a hundred small groups run a hundred idle runtimes.

use er::*;

#[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
#[derive(Er)]
pub(crate) enum RuntimeError {
    Thread,
    Runtime,
    Stopped,
}

/// The Tokio side, shared by every group. It lives as long as the process, so a group keeps
/// shutting down after the runtime that started it is gone.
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
                    // The caller can leave while the shared runtime starts.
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
