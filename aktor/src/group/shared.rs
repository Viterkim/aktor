use crate::lock::Mutex;
use er::*;
use std::sync::mpsc;

#[derive(Er)]
pub(crate) enum RuntimeError {
    Thread,
    Runtime,
    Stopped,
}

pub(crate) fn runtime() -> ErResult<tokio::runtime::Handle, RuntimeError> {
    static SHARED: Mutex<Option<tokio::runtime::Handle>> = Mutex::new(None);

    let mut shared = SHARED.lock();

    if let Some(handle) = &*shared {
        return Ok(handle.clone());
    }

    // No `aktor_slot` in here, its `wait()` gives up in a thread that's being cut and this can run in one.
    let (started, ready) = mpsc::channel();

    crate::impls::spawn_thread(
        "aktor",
        Box::new(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .er(RuntimeError::runtime)
            {
                Ok(runtime) => {
                    if started.send(Ok(runtime.handle().clone())).is_ok() {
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

    let handle = ready.recv().er(RuntimeError::stopped)??;

    *shared = Some(handle.clone());
    Ok(handle)
}
