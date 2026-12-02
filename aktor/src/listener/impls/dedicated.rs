use super::super::*;
#[cfg(feature = "tokio")]
use tokio::task;

impl<T: Send + 'static> OwnerThread<T> {
    #[cfg(not(target_family = "wasm"))]
    pub fn new(thread: thread::JoinHandle<T>, life: Option<ThreadLife>) -> Self {
        Self {
            thread: Some(thread),
            life,
            reap: |thread, life| life.reap(thread),
        }
    }
}
impl<T> OwnerThread<T> {
    pub fn join(mut self) -> thread::Result<T> {
        let Some(thread) = self.thread.take() else {
            return Err(Box::new("actor thread was already joined"));
        };
        let joined = thread.join();

        self.life = None;
        joined
    }
}
impl<T> Drop for OwnerThread<T> {
    fn drop(&mut self) {
        // Nobody waited for the join. The group keeps counting the thread until it's really gone.
        if let (Some(thread), Some(life)) = (self.thread.take(), self.life.take()) {
            (self.reap)(thread, life);
        }
    }
}

#[cfg(not(target_family = "wasm"))]
impl<S: Send + 'static> Dedicated<S> {
    /// Starts an owner thread. The group counts it as running until the OS join returns.
    pub fn spawn(
        name: String,
        life: Option<ThreadLife>,
        finished: watch::Receiver<bool>,
        owner: impl FnOnce() -> Option<S> + Send + 'static,
    ) -> std::io::Result<Self> {
        #[cfg(test)]
        if crate::executor::FAIL_SPAWN.with(|setting| setting.get()) == Some("aktor owner") {
            return Err(std::io::Error::other("injected owner thread failure"));
        }

        let name = if name.contains('\0') {
            name.replace('\0', "�")
        } else {
            name
        };
        let thread = thread::Builder::new().name(name).spawn(owner)?;

        // A guard inside the thread would let go before its thread local destructors ran.
        Ok(Self {
            thread: OwnerThread::new(thread, life),
            finished,
        })
    }
}

impl<S> Dedicated<S> {
    pub async fn wait(&mut self) {
        // Closing the last sender also means the owner is done.
        match self.finished.changed().await {
            Ok(()) | Err(_) => {}
        }
    }

    pub fn join(self) -> Result<S, DedicatedJoinError> {
        match self.thread.join() {
            Ok(Some(state)) => Ok(state),
            Err(payload) => Err(DedicatedJoinError::Panic(crate::report::user_report(
                crate::panic::panic_tree(&payload).er_snapshot(),
            ))),
            Ok(None) => Err(DedicatedJoinError::MissingState),
        }
    }

    /// Join without blocking the async runtime.
    #[cfg(feature = "tokio")]
    pub async fn join_async(mut self) -> Result<S, DedicatedJoinError>
    where
        S: Send + 'static,
    {
        self.wait().await;

        match task::spawn_blocking(move || self.join()).await {
            Ok(joined) => joined,
            Err(error) if error.is_panic() => {
                Err(DedicatedJoinError::Panic(crate::report::user_report(
                    crate::panic::panic_tree(&error.into_panic()).er_snapshot(),
                )))
            }
            Err(error) => Err(DedicatedJoinError::Join(error)),
        }
    }
}
