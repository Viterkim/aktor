pub mod runner;

mod channel;
mod completion;
mod error;
mod handle;
mod mailbox;
mod owner;
mod shared;

pub use channel::channel;
#[cfg(all(test, feature = "std", aktor_cross_core))]
pub use channel::channel_with_inbox;
#[cfg(aktor_cross_core)]
pub use channel::cross_core_channel;

use super::*;

impl EndWait {
    #[cfg(feature = "std")]
    pub async fn track<F: Future>(&self, end: F) -> F::Output {
        self.began.set(true);
        let mut turn = crate::turn::Turn::default();
        let mut end = core::pin::pin!(end);

        core::future::poll_fn(|cx| {
            let progress = turn.poll_end(cx, end.as_mut());
            self.operation.set(turn.waiting());
            progress
        })
        .await
    }

    #[cfg(not(feature = "std"))]
    pub async fn track<F: Future>(&self, end: F) -> F::Output {
        self.began.set(true);
        end.await
    }

    pub fn exit<T>(&self, ended: &Option<T>) -> crate::OwnerExit {
        match (ended, self.began.get()) {
            (Some(_), _) => crate::OwnerExit::Released,
            (None, true) => crate::OwnerExit::Terminated,
            (None, false) => crate::OwnerExit::EndNotStarted,
        }
    }

    #[cfg(feature = "std")]
    pub fn timeout(&self) -> Option<String> {
        self.operation.get().map(crate::turn::end_timeout)
    }
}
