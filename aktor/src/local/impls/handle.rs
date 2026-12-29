use super::super::*;
use core::future::poll_fn;

#[cfg(any(aktor_task, aktor_browser_local))]
impl<S, Role, Member: Copy> AktorLocal<S, Role, Member> {
    pub(crate) fn manage_on(
        &self,
        name: alloc::string::String,
        kind: crate::AktorExecution,
        kill: crate::AktorKillSwitch,
    ) -> AktorLocal<S, Role> {
        let id = kill.actor_id();
        self.inner.completion.runner.set(kill.is_runner());
        self.inner.set_group(name, kind, StopSignal::Native(kill));
        self.with_membership(id)
    }

    pub(crate) fn downgrade(&self) -> WeakHandle<S, Role, Member> {
        WeakHandle {
            inner: Rc::downgrade(&self.inner),
            membership: self.membership,
            role: PhantomData,
        }
    }
}
impl<S, Role, Member: Copy> AktorLocal<S, Role, Member> {
    pub(crate) async fn observe_ready(&self) -> bool {
        let completion = &self.inner.completion;
        let changed = completion.changed.listen();

        poll_fn(|cx| {
            changed.register(cx);
            completion.ready.get().map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    pub(crate) fn typed<T, NewRole>(self) -> AktorLocal<T, NewRole, Member> {
        self.with_membership(self.membership)
    }
}
impl<S, Role> AktorLocal<S, Role> {
    pub(crate) fn home(&self) -> (crate::ActorId, Option<String>) {
        let group = self.inner.completion.group.borrow();
        let name = group.as_ref().map(|(name, ..)| String::from(&**name));
        (self.membership, name)
    }
}
impl<S, Role, Member: Copy> Clone for AktorLocal<S, Role, Member> {
    fn clone(&self) -> Self {
        self.with_membership(self.membership)
    }
}
impl<S, Role, Member> Drop for AktorLocal<S, Role, Member> {
    fn drop(&mut self) {
        self.inner.release();
    }
}

#[cfg(any(aktor_task, aktor_browser_local))]
impl<S, Role, Member: Copy> WeakHandle<S, Role, Member> {
    pub(crate) async fn wait_closing(&self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let changed = inner.closed.listen();

        poll_fn(|cx| {
            changed.register(cx);

            if inner.is_open() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    pub(crate) fn upgrade(&self) -> Option<AktorLocal<S, Role, Member>> {
        let inner = self.inner.upgrade()?;

        if !inner.is_open() {
            return None;
        }

        inner.hold();
        Some(AktorLocal {
            inner,
            membership: self.membership,
            role: PhantomData,
        })
    }
}
