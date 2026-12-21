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
                cx.waker().wake_by_ref();
                core::task::Poll::Pending
            }
        })
        .await;
    }
}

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
    pub async fn wait(self, duration: Duration) {
        match self {
            #[cfg(all(feature = "tokio", not(target_family = "wasm")))]
            Self::Tokio => tokio::time::sleep(duration).await,
            #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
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
