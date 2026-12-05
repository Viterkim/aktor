use super::super::*;
use core::future::poll_fn;

impl<S, Role, Clock, End, Member: Copy> Handle<S, Role, Clock, End, Member> {
    pub(crate) async fn wait_closing(&self) {
        let changed = self.inner.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);

            if self.inner.open.get() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        all(feature = "browser_local", target_family = "wasm")
    ))]
    pub(crate) fn manage_on(
        &self,
        name: alloc::string::String,
        kind: crate::AktorExecution,
        kill: crate::AktorKillSwitch,
    ) -> Handle<S, Role, Clock, End> {
        let id = kill.actor_id();
        self.inner
            .completion
            .set_group(name, kind, StopSignal::Native(kill));
        self.with_membership(id)
    }

    /// The group this actor started in is closing, a runner refuses new jobs from then on.
    #[cfg(all(
        feature = "browser_local",
        target_family = "wasm",
        target_os = "unknown"
    ))]
    pub(crate) fn group_stopping(&self) -> bool {
        self.inner
            .completion
            .group
            .borrow()
            .as_ref()
            .is_some_and(|(_, _, stop)| stop.is_stopping())
    }

    pub fn downgrade(&self) -> WeakHandle<S, Role, Clock, End, Member> {
        WeakHandle {
            inner: Rc::downgrade(&self.inner),
            result: Rc::downgrade(&self.result),
            membership: self.membership,
            role: PhantomData,
        }
    }

    pub(crate) async fn observe_ready(&self) -> Result<(), (SharedOwnerError<()>, ErSnapshot)> {
        self.completion().observe_startup().await
    }

    pub(crate) fn bind_role<NewRole>(self) -> Handle<S, NewRole, Clock, End, Member> {
        self.inner.handles.set(self.inner.handles.get() + 1);

        Handle {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }

    /// Wait for this mailbox owner without asking it to stop.
    pub fn completion(&self) -> Completion<End> {
        Completion {
            inner: self.inner.completion.clone(),
            result: self.result.clone(),
        }
    }
}
impl<S, Role, Clock, End> Handle<S, Role, Clock, End, ()> {
    /// Stop serving calls, `end` still runs. Shutdown does this once an actor's grace is up.
    pub(crate) fn cancel_calls(&self) {
        self.inner.cancelled.set(true);
        self.inner.closed.notify();
    }

    /// Start closing now, queued calls finish before cleanup.
    pub fn shutdown(&self) -> Completion<End> {
        self.inner.close();
        self.completion()
    }
}

impl<S, Role, Clock, End, Member: Copy> Clone for Handle<S, Role, Clock, End, Member> {
    fn clone(&self) -> Self {
        self.with_membership(self.membership)
    }
}
impl<S, Role, Clock, End, Member> Drop for Handle<S, Role, Clock, End, Member> {
    fn drop(&mut self) {
        let handles = self.inner.handles.get() - 1;

        self.inner.handles.set(handles);

        if handles == 0 {
            self.inner.close();
        }
    }
}

impl<S, Role, Clock, End, Member: Copy> WeakHandle<S, Role, Clock, End, Member> {
    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        all(
            feature = "browser_local",
            target_family = "wasm",
            target_os = "unknown"
        )
    ))]
    pub(crate) async fn wait_closing(&self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let changed = inner.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);

            if inner.open.get() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        all(
            feature = "browser_local",
            target_family = "wasm",
            target_os = "unknown"
        )
    ))]
    pub(crate) fn shutdown(&self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.close();
        }
    }

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        all(
            feature = "browser_local",
            target_family = "wasm",
            target_os = "unknown"
        )
    ))]
    pub(crate) fn cancel_calls(&self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.cancelled.set(true);
            inner.closed.notify();
        }
    }

    pub fn upgrade(&self) -> Option<Handle<S, Role, Clock, End, Member>> {
        let inner = self.inner.upgrade()?;

        if !inner.open.get() {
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
impl<S, Role, Clock, End, Member: Copy> Clone for WeakHandle<S, Role, Clock, End, Member> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            result: self.result.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
