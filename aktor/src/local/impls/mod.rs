pub mod runner;

mod channel;
mod completion;
mod error;
mod handle;
mod inner;
mod owner;

pub use channel::channel;
pub(crate) use channel::closed_channel;

use super::*;

impl<E> Completion<E> {
    async fn observe_startup(&self) -> Result<(), (SharedOwnerError<()>, ErSnapshot)> {
        let changed = self.inner.changed.listen();

        core::future::poll_fn(|context| {
            changed.register(context);

            match self.inner.ready.borrow().clone() {
                Some(Ok(())) => Poll::Ready(Ok(())),
                Some(Err(error)) => Poll::Ready(Err(SharedOwnerError::from_failure(
                    error,
                    &self.inner.diagnostics.borrow(),
                    &[],
                ))),
                None => Poll::Pending,
            }
        })
        .await
    }
}

#[cfg(not(feature = "std"))]
impl Dead {
    /// Without the turn a call into a closed actor just never wakes.
    fn pending<T>(&mut self, _: &mut core::task::Context<'_>) -> Poll<T> {
        Poll::Pending
    }
}
