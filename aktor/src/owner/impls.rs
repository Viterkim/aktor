use super::*;
use crate::queue;
use core::future::Future;

impl<S: 'static> Aktor<S> {
    pub(crate) fn closed_handle(name: &str, kill: crate::AktorKillSwitch) -> Self {
        let (handle, mailbox) = queue::closed_channel();

        handle.admission.manage(kill.clone(), name);
        handle.admission.shutdown();
        drop(mailbox);

        Self {
            handle: Handle::new(handle),
            kill,
        }
    }
}
impl<S, Role> Aktor<S, Role> {
    /// Run a job beside this actor's calls. During close, the job is dropped and its receipt
    /// resolves to `AktorJobError::Dropped`.
    #[track_caller]
    pub fn spawn<O, E>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorJob,
    ) -> crate::AktorOwnerTask<O::Value, E>
    where
        O: crate::AktorJobOutput<E> + 'static,
        E: Send + Sync + 'static,
        O::Value: Send + 'static,
    {
        self.handle
            .inner
            .spawn(work, policy, crate::queue::JobFrom::Member)
    }

    pub(crate) fn bind_role<NewRole>(self) -> Aktor<S, NewRole> {
        Aktor {
            handle: self.handle.bind_role(),
            kill: self.kill,
        }
    }
}
impl<S, Role> Clone for Aktor<S, Role> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            kill: self.kill.clone(),
        }
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        feature = "wasm_browser_workers",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
impl<S, R> crate::start_context::Application for Aktor<S, R> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.kill.clone()
    }
}

#[cfg(all(feature = "remote", unix))]
impl<S, Role> From<Aktor<S, Role>> for Handle<S, Role> {
    fn from(actor: Aktor<S, Role>) -> Self {
        actor.handle
    }
}
