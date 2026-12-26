use crate::AktorInstant;
use core::time::Duration;

pub async fn yield_owner() {
    #[cfg(target_family = "wasm")]
    crate::slot::yield_now().await;

    #[cfg(not(target_family = "wasm"))]
    {
        let mut yielded = false;

        core::future::poll_fn(|cx| {
            if yielded {
                core::task::Poll::Ready(())
            } else {
                yielded = true;
                crate::waker::again(cx, crate::waker::at_hand);
                core::task::Poll::Pending
            }
        })
        .await;
    }
}

#[derive(Clone, Copy)]
pub enum Clock {
    #[cfg(aktor_tokio)]
    Tokio,
    #[cfg(aktor_std_thread)]
    Std,
    #[cfg(target_family = "wasm")]
    Browser,
}
impl Clock {
    /// Tokio has its own coop budget. Everywhere else a full queue would keep timers and other tasks waiting.
    pub fn yields(self) -> bool {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio => false,
            #[cfg(aktor_std_thread)]
            Self::Std => true,
            #[cfg(target_family = "wasm")]
            Self::Browser => true,
        }
    }

    pub async fn wait_until(self, at: AktorInstant) {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio => crate::group::shutdown::timer_at_instant(at).await,
            #[cfg(aktor_std_thread)]
            Self::Std => crate::executor::sleep_until(at).await,
            #[cfg(target_family = "wasm")]
            Self::Browser => crate::group::shutdown::sleep_until(at).await,
        }
    }

    pub async fn wait(self, duration: Duration) {
        match self {
            #[cfg(aktor_tokio)]
            Self::Tokio => tokio::time::sleep(duration).await,
            #[cfg(aktor_std_thread)]
            Self::Std => {
                let deadline = crate::group::shutdown_deadline(std::time::Instant::now(), duration);
                crate::executor::sleep_until(deadline).await;
            }
            #[cfg(target_family = "wasm")]
            Self::Browser => {
                let deadline =
                    crate::group::shutdown_deadline(crate::group::Instant::now(), duration);
                crate::group::shutdown::sleep_until(deadline).await;
            }
        }
    }
}
