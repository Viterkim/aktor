use super::super::*;

impl<S, Role> Handle<S, Role> {
    pub(crate) fn new(inner: Arc<HandleInner<Message<S>>>) -> Self {
        Self {
            inner,
            role: PhantomData,
        }
    }

    pub fn capacity(&self) -> usize {
        self.inner.sender.capacity()
    }

    /// Another handle to the same actor.
    fn new_handle(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            role: PhantomData,
        }
    }

    /// Change the type role, keeping the same queue.
    #[cfg(all(
        any(feature = "std_thread", feature = "tokio"),
        not(target_family = "wasm")
    ))]
    pub(crate) fn bind_role<R>(self) -> Handle<S, R> {
        Handle {
            inner: self.inner,
            role: PhantomData,
        }
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    /// The remote listener stops admitting sessions when the actor closes.
    pub async fn wait_closing(&self) {
        let mut changed = self.inner.admission.watch();
        let mut finished = self.inner.finished.clone();

        loop {
            if self.inner.admission.phase().is_closing() || self.inner.sender.is_closed() {
                return;
            }

            tokio::select! {
                _ = changed.changed() => {},
                _ = finished.changed() => return,
            }
        }
    }
}

impl<S, Role> Clone for Handle<S, Role> {
    fn clone(&self) -> Self {
        self.new_handle()
    }
}
impl<S, Role> core::fmt::Debug for Handle<S, Role> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("Handle")
            .field("state", &core::any::type_name::<S>())
            .field("closed", &self.inner.sender.is_closed())
            .finish()
    }
}
