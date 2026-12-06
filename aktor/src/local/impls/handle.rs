use super::super::*;
use core::future::poll_fn;

impl<S, Role, Clock, Member: Copy> Handle<S, Role, Clock, Member> {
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

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        aktor_browser_local
    ))]
    pub(crate) fn manage_on(
        &self,
        name: alloc::string::String,
        kind: crate::AktorExecution,
        kill: crate::AktorKillSwitch,
    ) -> Handle<S, Role, Clock> {
        let id = kill.actor_id();
        self.inner.set_group(name, kind, StopSignal::Native(kill));
        self.with_membership(id)
    }

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        aktor_browser_local
    ))]
    pub(crate) fn downgrade(&self) -> WeakHandle<S, Role, Clock, Member> {
        WeakHandle {
            inner: Rc::downgrade(&self.inner),
            result: Rc::downgrade(&self.result),
            membership: self.membership,
            role: PhantomData,
        }
    }

    pub(crate) async fn observe_ready(&self) -> Result<(), (SharedOwnerError, ErSnapshot)> {
        self.owner_completion().observe_startup().await
    }

    /// The owner's own completion, setup watches it on every handle.
    pub(crate) fn owner_completion(&self) -> Completion {
        Completion {
            inner: self.inner.jobs.completion.clone(),
            result: self.result.clone(),
        }
    }

    pub(crate) fn bind_role<NewRole>(self) -> Handle<S, NewRole, Clock, Member> {
        self.inner.handles.set(self.inner.handles.get() + 1);

        Handle {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
// The driver closes mailboxes and waits for their owners through these internal methods.
// Callers wait for the group or runner's report.
impl<S, Role, Clock> Handle<S, Role, Clock, ()> {
    /// Wait for this mailbox owner without asking it to stop.
    pub(crate) fn completion(&self) -> Completion {
        self.owner_completion()
    }

    /// Cut calls and cleanup once the actor runs out of grace.
    pub(crate) fn cancel_calls(&self) {
        self.inner.cancelled.set(true);
        self.inner.jobs.wake(&self.inner.jobs.closed);
    }

    /// Start closing now, queued calls finish before cleanup.
    pub(crate) fn shutdown(&self) -> Completion {
        self.inner.close();
        self.completion()
    }
}

impl<S, Role, Clock, Member: Copy> Clone for Handle<S, Role, Clock, Member> {
    fn clone(&self) -> Self {
        self.with_membership(self.membership)
    }
}
impl<S, Role, Clock, Member> Drop for Handle<S, Role, Clock, Member> {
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
impl<S, Role, Clock, Member: Copy> WeakHandle<S, Role, Clock, Member> {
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

    pub(crate) fn upgrade(&self) -> Option<Handle<S, Role, Clock, Member>> {
        let inner = self.inner.upgrade()?;

        if !inner.jobs.is_open() {
            return None;
        }

        let result = self.result.upgrade()?;
        inner.handles.set(inner.handles.get() + 1);
        Some(Handle {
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
impl<S, Role, Clock, Member: Copy> Clone for WeakHandle<S, Role, Clock, Member> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
