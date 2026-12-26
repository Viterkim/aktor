use super::*;
use core::{future::poll_fn, sync::atomic::Ordering, task::Poll};

pub async fn tick<M>(handle: Weak<HandleInner<M>>, mut interval: Interval<M>, clock: Clock) {
    let state = Arc::new(DueState::default());

    loop {
        clock.wait(interval.every).await;

        let message = (interval.message)(Due(state.clone()));
        let Some(handle) = handle.upgrade() else {
            return;
        };

        match handle.sender.commit_service(message, false) {
            Ok(ready) => ready.wake(&handle.admission),
            Err(_) => return,
        }

        drop(handle);

        poll_fn(|cx| {
            if !state.done.load(Ordering::Acquire) {
                state.waker.register(cx.waker());
                if !state.done.load(Ordering::Acquire) {
                    return Poll::Pending;
                }

                drop(state.waker.take());
            }

            state.done.store(false, Ordering::Relaxed);
            Poll::Ready(())
        })
        .await;
    }
}
