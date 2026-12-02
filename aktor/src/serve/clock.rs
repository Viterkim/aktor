use core::time::Duration;

pub async fn yield_owner() {
    #[cfg(target_family = "wasm")]
    crate::timeout::browser_sleep(Duration::ZERO).await;

    #[cfg(not(target_family = "wasm"))]
    {
        let mut yielded = false;

        core::future::poll_fn(|cx| {
            if yielded {
                core::task::Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                core::task::Poll::Pending
            }
        })
        .await;
    }
}

/// The time an actor's host keeps, for its intervals.
#[derive(Clone, Copy)]
pub enum Clock {
    #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
    Tokio,
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    Std,
    #[cfg(target_family = "wasm")]
    Browser,
}
impl Clock {
    pub fn deadline(self, duration: Duration) -> Option<Deadline> {
        match self {
            #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
            Self::Tokio => tokio::time::Instant::now()
                .checked_add(duration)
                .map(Deadline::Tokio),
            #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
            Self::Std => Some(Deadline::Std(crate::group::shutdown_deadline(
                std::time::Instant::now(),
                duration,
            ))),
            #[cfg(target_family = "wasm")]
            Self::Browser => Some(Deadline::Browser(crate::group::shutdown_deadline(
                crate::group::Instant::now(),
                duration,
            ))),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Deadline {
    #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
    Tokio(tokio::time::Instant),
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    Std(std::time::Instant),
    #[cfg(target_family = "wasm")]
    Browser(crate::group::Instant),
}
impl Deadline {
    pub async fn wait(self) {
        match self {
            #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
            Self::Tokio(deadline) => tokio::time::sleep_until(deadline).await,
            #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
            Self::Std(deadline) => crate::executor::sleep_until(deadline).await,
            #[cfg(target_family = "wasm")]
            Self::Browser(deadline) => {
                crate::group::shutdown::sleep_until(deadline).await;
            }
        }
    }
}
