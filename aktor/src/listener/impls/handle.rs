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

    fn new_handle(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            role: PhantomData,
        }
    }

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

    /// Whether the running actor lives in the same app or runner as this one.
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub fn beside_me(&self) -> bool {
        self.inner
            .admission
            .owner
            .get()
            .is_some_and(|owner| crate::owner_tasks::inside_group(&owner.kill))
    }

    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    pub async fn wait_closing(&self) {
        let mut finished = self.inner.finished.clone();

        if self.inner.sender.is_closed() {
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
