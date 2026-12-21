use super::super::*;
use crate::panic::panic_report;
#[cfg(feature = "tokio")]
use tokio::task;

impl<T: Send + 'static> OwnerThread<T> {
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
        if let (Some(thread), Some(life)) = (self.thread.take(), self.life.take()) {
            (self.reap)(thread, life);
        }
    }
}

impl<S: Send + 'static> Dedicated<S> {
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
        let owner: Box<dyn FnOnce() -> Option<S> + Send> = Box::new(owner);
        let thread = thread::Builder::new().name(name).spawn(owner)?;

        // A guard inside the thread would let go before its thread local destructors ran.
        Ok(Self {
            thread: OwnerThread::new(thread, life),
            finished,
        })
    }
}

#[derive(Er)]
pub(crate) enum DedicatedJoinError {
    Panicked,
    MissingState,
    #[cfg(feature = "tokio")]
    Join,
    #[cfg(feature = "std_thread")]
    Reaper,
    #[cfg(feature = "std_thread")]
    ReaperGone,
}
impl<S> Dedicated<S> {
    pub async fn wait(&mut self) {
        match self.finished.changed().await {
            Ok(()) | Err(_) => {}
        }
    }

    pub fn join(self) -> ErResult<S, DedicatedJoinError> {
        match self.thread.join() {
            Ok(Some(state)) => Ok(state),
            Ok(None) => er_bail!(DedicatedJoinError::MissingState),
            Err(payload) => er_bail!(DedicatedJoinError::Panicked, panic_report(payload)),
        }
    }

    #[cfg(feature = "tokio")]
    pub async fn join_async(mut self) -> ErResult<S, DedicatedJoinError>
    where
        S: Send + 'static,
    {
        self.wait().await;

        match task::spawn_blocking(move || self.join()).await {
            Ok(joined) => joined,
            Err(error) => match error.try_into_panic() {
                Ok(payload) => er_bail!(DedicatedJoinError::Panicked, panic_report(payload)),
                Err(error) => er_bail!(DedicatedJoinError::Join, error),
            },
        }
    }
}
