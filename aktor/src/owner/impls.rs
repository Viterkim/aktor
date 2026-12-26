use super::*;
use core::future::Future;

impl<S> Aktor<S> {
    pub(crate) fn new(handle: Arc<HandleInner<Message>>, kill: AktorKillSwitch) -> Self {
        Self {
            handle: Handle::new(handle),
            kill,
        }
    }
}
impl<S, Role> Aktor<S, Role> {
    #[track_caller]
    pub fn spawn<O, Form: 'static>(
        &self,
        work: impl Future<Output = O> + Send + 'static,
        policy: crate::AktorAtStop,
    ) -> crate::AktorJobReceipt<O::Value, O::Err>
    where
        O: crate::AktorJobOutput<Form> + 'static,
        O::Err: Send + 'static,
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

impl<S, R> crate::start_context::Application for Aktor<S, R> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.kill.clone()
    }
}

#[cfg(aktor_remote)]
impl<S, Role> From<Aktor<S, Role>> for Handle<S, Role> {
    fn from(actor: Aktor<S, Role>) -> Self {
        actor.handle
    }
}

shows! {
    [S, Role] Aktor<S, Role> (actor => name: actor.handle.inner.admission.name());
}
