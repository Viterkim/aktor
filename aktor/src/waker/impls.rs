use super::*;
#[cfg(any(aktor_cross_core, not(aktor_browser_threads)))]
use crate::lock;
use core::{
    future::poll_fn,
    task::{Context, Poll},
};

impl StoredWaker {
    #[inline]
    pub fn of(cx: &Context<'_>) -> Self {
        Self(Some(cx.waker().clone()))
    }

    #[cfg(aktor_task)]
    pub fn try_of(cx: &Context<'_>) -> Self {
        match crate::panic::catch(|| Self::of(cx)) {
            Ok(waker) => waker,
            Err(payload) => {
                report_waker_panic(payload);
                Self::default()
            }
        }
    }

    #[inline]
    pub fn is(&self, waker: &Waker) -> bool {
        self.0.as_ref().is_some_and(|stored| same(stored, waker))
    }

    #[cfg(any(aktor_task, feature = "local"))]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    #[inline]
    pub fn take(&mut self) -> Self {
        Self(self.0.take())
    }

    #[inline]
    pub fn replace(&mut self, waker: Self) -> Self {
        core::mem::replace(self, waker)
    }

    #[inline]
    pub fn wake(mut self, caught: impl FnOnce(Payload)) {
        if let Some(waker) = self.0.take()
            && let Some(payload) = attempt(|| waker.wake())
        {
            caught(payload);
        }
    }

    #[cfg(any(aktor_stopping, feature = "local"))]
    #[inline]
    pub fn wake_by_ref(&self, caught: impl FnOnce(Payload)) {
        if let Some(waker) = &self.0
            && let Some(payload) = attempt(|| waker.wake_by_ref())
        {
            caught(payload);
        }
    }

    #[cfg(all(feature = "std", any(aktor_shared_group, feature = "local")))]
    #[inline]
    pub fn pass_on(&self) {
        if let Some(waker) = &self.0 {
            waker.wake_by_ref();
        }
    }

    #[cfg(any(aktor_cross_core, aktor_shared_group, aktor_task))]
    pub fn drop_with(mut self, caught: impl FnOnce(Payload)) {
        if let Some(waker) = self.0.take()
            && let Some(payload) = attempt(|| drop(waker))
        {
            caught(payload);
        }
    }
}
impl From<Waker> for StoredWaker {
    #[inline]
    fn from(waker: Waker) -> Self {
        Self(Some(waker))
    }
}
impl Drop for StoredWaker {
    #[inline]
    fn drop(&mut self) {
        if let Some(waker) = self.0.take()
            && let Some(payload) = attempt(|| drop(waker))
        {
            report_waker_panic(payload);
        }
    }
}

#[cfg(any(aktor_shared_group, aktor_task))]
struct GuardedWaker<F: Fn(Payload)> {
    waker: StoredWaker,
    caught: F,
}
#[cfg(any(aktor_shared_group, aktor_task))]
impl<F: Fn(Payload) + Send + Sync> std::task::Wake for GuardedWaker<F> {
    fn wake(self: std::sync::Arc<Self>) {
        self.waker.wake_by_ref(&self.caught);
    }
}
#[cfg(any(aktor_shared_group, aktor_task))]
impl<F: Fn(Payload)> Drop for GuardedWaker<F> {
    fn drop(&mut self) {
        self.waker.take().drop_with(&self.caught);
    }
}

#[cfg(any(aktor_shared_group, aktor_task))]
pub fn guarded_waker(cx: &Context<'_>, caught: impl Fn(Payload) + Send + Sync + 'static) -> Waker {
    let waker = StoredWaker::of(cx);
    std::sync::Arc::new(GuardedWaker { waker, caught }).into()
}

#[cfg(any(aktor_stopping, feature = "local"))]
pub fn wake_all(wakers: impl IntoIterator<Item = StoredWaker>, mut caught: impl FnMut(Payload)) {
    for waker in wakers {
        waker.wake(&mut caught);
    }
}

#[cfg(any(aktor_threads, feature = "bevy"))]
pub fn wake_atomic(waker: &futures_util::task::AtomicWaker, caught: impl FnOnce(Payload)) {
    StoredWaker(waker.take()).wake(caught);
}

/// Give other tasks a chance to run. In a browser this yields to the event loop.
pub async fn aktor_yield() {
    #[cfg(aktor_browser_threads)]
    crate::work::Work::needs_event_loop("Use aktor_yield in a browser task.");

    #[cfg(aktor_browser)]
    crate::slot::yield_now().await;

    #[cfg(aktor_tokio)]
    if !crate::turn::Turn::is_blocked() {
        return tokio::task::yield_now().await;
    }

    #[cfg(not(aktor_browser))]
    yield_once().await;
}

pub async fn yield_once() {
    let mut yielded = false;

    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            wake_current(cx, report_waker_panic);
            Poll::Pending
        }
    })
    .await;
}

pub fn wake_current(cx: &Context<'_>, caught: impl FnOnce(Payload)) {
    if let Some(payload) = attempt(|| cx.waker().wake_by_ref()) {
        caught(payload);
    }
}

fn attempt(action: impl FnOnce()) -> Option<Payload> {
    #[cfg(all(feature = "std", any(aktor_shared_group, feature = "local")))]
    {
        crate::panic::catch(action).err()
    }
    #[cfg(all(feature = "std", not(any(aktor_shared_group, feature = "local"))))]
    {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(action)).err()
    }
    #[cfg(not(feature = "std"))]
    {
        action();
        None
    }
}

#[cfg(aktor_works)]
pub fn with_panic_handler<R>(handler: impl Fn(Payload) + 'static, action: impl FnOnce() -> R) -> R {
    struct RestoreHandler(Option<PanicHandler>);
    impl Drop for RestoreHandler {
        fn drop(&mut self) {
            let outer = self.0.take();
            drop(PANIC_HANDLER.try_with(|handler| handler.replace(outer)));
        }
    }

    let handler: PanicHandler = alloc::rc::Rc::new(handler);
    let _outer = RestoreHandler(
        PANIC_HANDLER
            .try_with(|now| now.replace(Some(handler)))
            .unwrap_or(None),
    );

    action()
}

#[cold]
pub fn report_waker_panic(payload: Payload) {
    #[cfg(not(feature = "std"))]
    let () = payload;

    #[cfg(aktor_works)]
    if let Some(handler) = PANIC_HANDLER
        .try_with(|handler| handler.borrow().clone())
        .unwrap_or(None)
    {
        return handler(payload);
    }
    #[cfg(aktor_works)]
    if let Some(work) = crate::work::Work::current() {
        return work.caught(payload);
    }
    #[cfg(all(feature = "std", feature = "local"))]
    if let Some(actor) = crate::stopping::local_jobs() {
        return actor.caught(payload);
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    crate::owner_tasks::unwinding(payload, None);
    // Dropping the panic payload can trigger another panic.
    #[cfg(all(feature = "std", not(any(aktor_threads, feature = "bevy"))))]
    core::mem::forget(payload);
}

// Tokio's `block_on` waker and its clone can point at two copies of the same vtable.
// `will_wake` then returns false on every poll.
#[inline]
pub fn same(old: &Waker, new: &Waker) -> bool {
    old.will_wake(new) || (old.data() == new.data() && old.vtable() == new.vtable())
}

#[cfg(any(aktor_cross_core, not(aktor_browser_threads)))]
impl Default for Waiter {
    fn default() -> Self {
        Self {
            waker: lock::new(StoredWaker::default()),
        }
    }
}
#[cfg(any(aktor_cross_core, not(aktor_browser_threads)))]
impl Waiter {
    pub fn register(&self, cx: &Context<'_>) {
        if let Some(replacement) = self.replacement(cx) {
            drop(self.replace(replacement));
        }
    }

    pub fn replacement(&self, cx: &Context<'_>) -> Option<StoredWaker> {
        let registered = lock::with(&self.waker, |waker| waker.is(cx.waker()));

        (!registered).then(|| StoredWaker::of(cx))
    }

    pub fn replace(&self, replacement: StoredWaker) -> StoredWaker {
        lock::with(&self.waker, |waker| waker.replace(replacement))
    }

    pub fn take(&self) -> StoredWaker {
        lock::with(&self.waker, StoredWaker::take)
    }
}
