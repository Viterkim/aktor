use super::super::*;
#[cfg(any(
    all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
    aktor_browser_local
))]
use core::future::poll_fn;

#[cfg(any(
    all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
    aktor_browser_local
))]
impl<S, Role, Member: Copy> AktorLocal<S, Role, Member> {
    pub(crate) async fn wait_closing(&self) {
        let changed = self.inner.jobs.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);

            if self.inner.jobs.is_open() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    pub(crate) fn manage_on(
        &self,
        name: alloc::string::String,
        kind: crate::AktorExecution,
        kill: crate::AktorKillSwitch,
    ) -> AktorLocal<S, Role> {
        let id = kill.actor_id();
        self.inner.jobs.completion.runner.set(kill.is_runner());
        self.inner.set_group(name, kind, StopSignal::Native(kill));
        self.with_membership(id)
    }

    pub(crate) fn downgrade(&self) -> WeakHandle<S, Role, Member> {
        WeakHandle {
            inner: Rc::downgrade(&self.inner),
            result: Rc::downgrade(&self.result),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
impl<S, Role, Member: Copy> AktorLocal<S, Role, Member> {
    pub(crate) async fn observe_ready(&self) -> Result<(), (SharedOwnerError, ErSnapshot)> {
        self.owner_completion().observe_startup().await
    }

    pub(crate) fn owner_completion(&self) -> Completion {
        Completion {
            inner: self.inner.jobs.completion.clone(),
            result: self.result.clone(),
        }
    }

    pub(crate) fn bind_role<NewRole>(self) -> AktorLocal<S, NewRole, Member> {
        self.inner.handles.set(self.inner.handles.get() + 1);

        AktorLocal {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
impl<S, Role> AktorLocal<S, Role> {
    pub(crate) fn home(&self) -> (crate::ActorId, Option<String>) {
        let group = self.inner.jobs.completion.group.borrow();
        let name = group.as_ref().map(|(name, ..)| String::from(&**name));
        (self.membership, name)
    }
}
impl<S, Role> AktorLocal<S, Role, ()> {
    pub(crate) fn cancel_calls(&self) {
        self.inner.cancelled.set(true);
        self.inner.jobs.wake(&self.inner.jobs.closed);
    }

    pub(crate) fn shutdown(&self) -> Completion {
        self.inner.close();
        self.owner_completion()
    }
}

impl<S, Role, Member: Copy> Clone for AktorLocal<S, Role, Member> {
    fn clone(&self) -> Self {
        self.with_membership(self.membership)
    }
}
impl<S, Role, Member> Drop for AktorLocal<S, Role, Member> {
    fn drop(&mut self) {
        let handles = self.inner.handles.get() - 1;

        self.inner.handles.set(handles);

        if handles == 0 {
            self.inner.close();
        }
    }
}

#[cfg(any(
    all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
    aktor_browser_local
))]
impl<S, Role, Member: Copy> WeakHandle<S, Role, Member> {
    pub(crate) async fn wait_closing(&self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let changed = inner.jobs.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);

            if inner.jobs.is_open() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    pub(crate) fn shutdown(&self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.close();
        }
    }

    pub(crate) fn cancel_calls(&self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.cancelled.set(true);
            inner.jobs.wake(&inner.jobs.closed);
        }
    }

    pub(crate) fn upgrade(&self) -> Option<AktorLocal<S, Role, Member>> {
        let inner = self.inner.upgrade()?;

        if !inner.jobs.is_open() {
            return None;
        }

        let result = self.result.upgrade()?;
        inner.handles.set(inner.handles.get() + 1);
        Some(AktorLocal {
            result,
            inner,
            membership: self.membership,
            role: PhantomData,
        })
    }
}
#[cfg(any(
    all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
    aktor_browser_local
))]
impl<S, Role, Member: Copy> Clone for WeakHandle<S, Role, Member> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
