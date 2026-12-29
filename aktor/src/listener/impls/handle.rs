use super::super::*;

impl<S, Role> Handle<S, Role> {
    pub(crate) fn new(inner: Arc<HandleInner<Message>>) -> Self {
        Self {
            inner,
            role: PhantomData,
        }
    }

    pub fn capacity(&self) -> usize {
        self.inner.sender.capacity()
    }

    pub(crate) fn bind_role<R>(self) -> Handle<S, R> {
        Handle::new(self.inner)
    }

    #[cfg(aktor_remote)]
    pub fn beside_me(&self) -> bool {
        let Some(owner) = self.inner.admission.owner.get() else {
            return false;
        };

        crate::owner_tasks::inside_group(&owner.kill)
            || crate::work::Work::current().is_some_and(|work| work.is_in(&owner.kill))
    }

    #[cfg(aktor_remote_server)]
    pub fn is_closing(&self) -> bool {
        self.inner.admission.is_closed()
    }

    #[cfg(aktor_remote)]
    pub async fn wait_closing(&self) {
        let mut finished = self.inner.finished.clone();

        if self.inner.admission.is_closed() {
            return;
        }

        tokio::select! {
            () = self.inner.admission.stop.stopped() => {}
            _ = finished.changed() => {}
        }
    }
}

impl<S, Role> Clone for Handle<S, Role> {
    fn clone(&self) -> Self {
        Self::new(self.inner.clone())
    }
}
shows! {
    [S, Role] Handle<S, Role> (handle => name: handle.inner.admission.name());
}
