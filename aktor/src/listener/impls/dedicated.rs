use super::super::*;
use crate::panic::panic_report;
use std::time::{Duration, Instant};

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

        // Keep `life` here. Inside the thread it would mark the actor finished before thread local destructors run.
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
    Reaper,
    ReaperGone,
}
impl<S> Dedicated<S> {
    pub async fn wait(&mut self) {
        let _ = self.finished.changed().await;
    }

    pub fn join(self) -> ErResult<S, DedicatedJoinError> {
        match self.thread.join() {
            Ok(Some(state)) => Ok(state),
            Ok(None) => er_bail!(DedicatedJoinError::MissingState),
            Err(payload) => er_bail!(DedicatedJoinError::Panicked, panic_report(payload)),
        }
    }

    pub async fn join_async(
        mut self,
        failed: impl FnOnce(ErTree<DedicatedJoinError>),
    ) -> ErResult<S, DedicatedJoinError>
    where
        S: Send + 'static,
    {
        self.wait().await;
        let (done, mut joined) = tokio::sync::oneshot::channel();

        let started = crate::group::start_reaper(move || drop(done.send(self.join())));
        if let Err(error) = started.er(DedicatedJoinError::reaper) {
            failed(error);

            loop {
                let retry_at = Instant::now() + Duration::from_millis(50);
                let waited = crate::group::shutdown::bounded(retry_at, &mut joined).await;
                if let Some(joined) = waited {
                    return joined.er(DedicatedJoinError::reaper_gone)?;
                }
                if crate::group::start_reaper(|| {}).is_ok() {
                    break;
                }
            }
        }

        joined.await.er(DedicatedJoinError::reaper_gone)?
    }
}
