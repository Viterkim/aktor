use super::*;
use crate::lock;
use core::task::Context;

impl Theirs {
    #[inline]
    pub fn of(cx: &Context<'_>) -> Self {
        Self(Some(cx.waker().clone()))
    }

    /// For when you hold something of the user's. A clone that panics is only reported, so the next poll tries again.
    #[cfg(aktor_task)]
    pub fn try_of(cx: &Context<'_>) -> Self {
        match crate::panic::catch(|| Self::of(cx)) {
            Ok(waker) => waker,
            Err(payload) => {
                at_hand(payload);
                Self::default()
            }
        }
    }

    #[inline]
    pub fn is(&self, waker: &Waker) -> bool {
        self.0.as_ref().is_some_and(|ours| same(ours, waker))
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
            && let Some(payload) = try_wake(waker)
        {
            caught(payload);
        }
    }

    #[cfg(any(aktor_stopping, feature = "local"))]
    #[inline]
    pub fn wake_by_ref(&self, caught: impl FnOnce(Payload)) {
        if let Some(waker) = &self.0
            && let Some(payload) = try_wake_by_ref(waker)
        {
            caught(payload);
        }
    }

    /// For a waker of ours around theirs. A panic does come out of this one, whoever wakes ours knows which report it
    /// belongs in.
    #[cfg(all(feature = "std", any(aktor_shared_group, feature = "local")))]
    #[inline]
    pub fn pass_on(&self) {
        if let Some(waker) = &self.0 {
            waker.wake_by_ref();
        }
    }

    /// Plain `drop` tells whoever is running here, that's right when it's their own old waker.
    #[cfg(any(aktor_cross_core, aktor_shared_group, aktor_task))]
    pub fn drop_with(mut self, caught: impl FnOnce(Payload)) {
        if let Some(waker) = self.0.take()
            && let Some(payload) = try_drop(waker)
        {
            caught(payload);
        }
    }
}
impl From<Waker> for Theirs {
    #[inline]
    fn from(waker: Waker) -> Self {
        Self(Some(waker))
    }
}
impl Drop for Theirs {
    #[inline]
    fn drop(&mut self) {
        if let Some(waker) = self.0.take() {
            release(waker);
        }
    }
}

#[cfg(any(aktor_shared_group, aktor_task))]
struct Told<F: Fn(Payload)> {
    waker: Theirs,
    caught: F,
}
#[cfg(any(aktor_shared_group, aktor_task))]
impl<F: Fn(Payload) + Send + Sync> std::task::Wake for Told<F> {
    fn wake(self: std::sync::Arc<Self>) {
        self.waker.wake_by_ref(&self.caught);
    }
}
#[cfg(any(aktor_shared_group, aktor_task))]
impl<F: Fn(Payload)> Drop for Told<F> {
    fn drop(&mut self) {
        self.waker.take().drop_with(&self.caught);
    }
}

/// For what we await from another crate, Tokio's oneshot wakes and drops the waker it's polled with by itself.
#[cfg(any(aktor_shared_group, aktor_task))]
pub fn ours(cx: &Context<'_>, caught: impl Fn(Payload) + Send + Sync + 'static) -> Waker {
    let waker = Theirs::of(cx);
    std::sync::Arc::new(Told { waker, caught }).into()
}

#[cfg(any(aktor_stopping, feature = "local"))]
pub fn wake_all(wakers: impl IntoIterator<Item = Theirs>, mut caught: impl FnMut(Payload)) {
    for waker in wakers {
        waker.wake(&mut caught);
    }
}

#[cfg(any(aktor_threads, feature = "bevy"))]
pub fn wake_atomic(waker: &futures_util::task::AtomicWaker, caught: impl FnOnce(Payload)) {
    Theirs(waker.take()).wake(caught);
}

#[cfg(any(aktor_stopping, feature = "local"))]
pub fn again(cx: &Context<'_>, caught: impl FnOnce(Payload)) {
    if let Some(payload) = try_wake_by_ref(cx.waker()) {
        caught(payload);
    }
}

fn try_wake(waker: Waker) -> Option<Payload> {
    attempt(|| waker.wake())
}

#[cfg(any(aktor_stopping, feature = "local"))]
fn try_wake_by_ref(waker: &Waker) -> Option<Payload> {
    attempt(|| waker.wake_by_ref())
}

fn try_drop(waker: Waker) -> Option<Payload> {
    attempt(|| drop(waker))
}

fn release(waker: Waker) {
    if let Some(payload) = try_drop(waker) {
        at_hand(payload);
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

/// For the user's code that runs outside of its work or actor, like an `on_stop` callback. `at_hand` can't
/// find anybody there, so `hears` gets it.
#[cfg(aktor_works)]
pub fn heard_by<R>(hears: impl Fn(Payload) + 'static, action: impl FnOnce() -> R) -> R {
    struct Outer(Option<Hears>);
    impl Drop for Outer {
        fn drop(&mut self) {
            let outer = self.0.take();
            drop(HEARS.try_with(|hears| hears.replace(outer)));
        }
    }

    let hears: Hears = alloc::rc::Rc::new(hears);
    let _outer = Outer(
        HEARS
            .try_with(|now| now.replace(Some(hears)))
            .unwrap_or(None),
    );

    action()
}

/// Without a work or an actor here there's no report, the panic hook has printed it already.
#[cold]
pub fn at_hand(payload: Payload) {
    #[cfg(not(feature = "std"))]
    let () = payload;

    #[cfg(aktor_works)]
    if let Some(hears) = HEARS
        .try_with(|hears| hears.borrow().clone())
        .unwrap_or(None)
    {
        return hears(payload);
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
    // Dropping it can panic again.
    #[cfg(all(feature = "std", not(any(aktor_threads, feature = "bevy"))))]
    core::mem::forget(payload);
}

// Tokio's block_on waker and its clone can point at two copies of the same vtable,
// then will_wake says no on every poll.
#[inline]
pub fn same(old: &Waker, new: &Waker) -> bool {
    old.will_wake(new) || (old.data() == new.data() && old.vtable() == new.vtable())
}

impl Default for Waiter {
    fn default() -> Self {
        Self {
            waker: lock::new(Theirs::default()),
        }
    }
}
impl Waiter {
    pub fn register(&self, cx: &Context<'_>) {
        if let Some(replacement) = self.replacement(cx) {
            drop(self.replace(replacement));
        }
    }

    pub fn replacement(&self, cx: &Context<'_>) -> Option<Theirs> {
        let registered = lock::with(&self.waker, |waker| waker.is(cx.waker()));

        (!registered).then(|| Theirs::of(cx))
    }

    pub fn replace(&self, replacement: Theirs) -> Theirs {
        lock::with(&self.waker, |waker| waker.replace(replacement))
    }

    pub fn take(&self) -> Theirs {
        lock::with(&self.waker, Theirs::take)
    }
}
