pub mod runner;

mod channel;
mod completion;
mod error;
mod handle;
mod inner;
mod owner;

pub use channel::channel;

use super::*;

impl Completion {
    async fn observe_startup(&self) -> Result<(), (SharedOwnerError, ErSnapshot)> {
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

impl EndWait {
    #[cfg(feature = "std")]
    pub async fn track<F: Future>(&mut self, end: F) -> F::Output {
        let mut turn = crate::turn::Turn::default();
        let mut end = core::pin::pin!(end);

        core::future::poll_fn(|cx| {
            let progress = turn.poll_end(cx, end.as_mut());
            self.operation = turn.waiting();
            progress
        })
        .await
    }

    #[cfg(not(feature = "std"))]
    pub fn track<F: Future>(&mut self, end: F) -> F {
        end
    }

    #[cfg(feature = "std")]
    pub fn timeout(&self) -> Option<String> {
        self.operation.map(crate::turn::end_timeout)
    }
}

#[cfg(not(feature = "std"))]
impl Dead {
    pub fn new(_: AktorOperation) -> Self {
        Self
    }

    pub fn fresh(&self) -> Self {
        Self
    }

    fn pending<T>(&mut self, _: &mut core::task::Context<'_>) -> Poll<T> {
        Poll::Pending
    }
}
