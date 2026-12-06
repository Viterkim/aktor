use super::super::*;
use core::future::{IntoFuture, poll_fn};

impl Completion {
    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        aktor_browser_local
    ))]
    pub(crate) fn cleanup_completed(&self) -> bool {
        self.inner.cleanup_completed.get()
    }

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        aktor_browser_local
    ))]
    pub(crate) fn init(&self) -> crate::InitState {
        self.inner.init.get()
    }

    #[cfg(any(
        all(any(feature = "tokio", feature = "bevy"), not(target_family = "wasm")),
        aktor_browser_local
    ))]
    /// Shutdown cut its calls or its `end`, so it ran past its grace.
    pub(crate) fn ran_past_grace(&self) -> bool {
        self.inner.cut_call.get() || self.inner.ran_out.get()
    }

    pub(crate) async fn observe(&self) -> Result<(), (SharedOwnerError, ErSnapshot)> {
        let changed = self.inner.changed.listen();

        poll_fn(|context| {
            changed.register(context);

            match self.result.outcome.borrow().clone() {
                Some(Ok(())) => Poll::Ready(Ok(())),
                Some(Err(error)) => Poll::Ready(Err(SharedOwnerError::from_failure(
                    error,
                    &self.inner.diagnostics.borrow(),
                    &self.result.later.borrow(),
                ))),
                None => Poll::Pending,
            }
        })
        .await
    }

    async fn reported(&self) -> Result<(), (SharedOwnerError, String)> {
        match self.observe().await {
            Ok(()) => Ok(()),
            Err((error, report)) => Err((error, report.er_report())),
        }
    }
}
impl IntoFuture for Completion {
    type Output = Result<(), (SharedOwnerError, String)>;
    type IntoFuture = LocalFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.reported().await })
    }
}
impl<'a> IntoFuture for &'a Completion {
    type Output = Result<(), (SharedOwnerError, String)>;
    type IntoFuture = LocalFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.reported())
    }
}
impl Clone for Completion {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            result: self.result.clone(),
        }
    }
}
