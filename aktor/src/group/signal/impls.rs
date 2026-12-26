use super::*;
use crate::{
    lock::lock,
    waker::{Payload, at_hand, wake_all},
};
use core::{
    future::{Future, poll_fn},
    ops::Deref,
    task::{Context, Poll},
};

pub fn channel<T>(value: T) -> (Sender<T>, Receiver<T>) {
    let sender = Sender {
        shared: Arc::new(Signal::new(value)),
    };
    let receiver = sender.subscribe();

    (sender, receiver)
}

impl<T> State<T> {
    fn empty(&mut self) -> Few<Slot> {
        self.free = None;
        self.waiting.take()
    }

    fn add(&mut self, waker: Theirs) -> usize {
        let place = self.free.and_then(|at| self.waiting.get_mut(at));
        let Some((at, place)) = self.free.zip(place) else {
            return self.waiting.push(Slot::Waiting(waker));
        };

        if let Slot::Free { next } = core::mem::replace(place, Slot::Waiting(waker)) {
            self.free = next;
        }
        at
    }
}

impl Slot {
    fn waker(self) -> Option<Theirs> {
        match self {
            Self::Waiting(waker) => Some(waker),
            Self::Free { .. } => None,
        }
    }
}

impl<T> Signal<T> {
    pub fn new(value: T) -> Self {
        Self(Mutex::new(State {
            value,
            revision: 0,
            senders: 1,
            waiting: Few::default(),
            free: None,
        }))
    }

    pub fn borrow(&self) -> Ref<'_, T> {
        Ref {
            state: lock(&self.0),
        }
    }

    pub fn send_catching(&self, value: T, caught: impl FnMut(Payload)) -> T {
        let (previous, waiting) = {
            let mut state = lock(&self.0);
            state.revision += 1;

            (core::mem::replace(&mut state.value, value), state.empty())
        };

        wake_all(waiting.into_iter().filter_map(Slot::waker), caught);
        previous
    }

    pub fn close(&self) {
        let waiting = {
            let mut state = lock(&self.0);
            state.senders -= 1;
            if state.senders != 0 {
                return;
            }

            state.empty()
        };

        wake_all(waiting.into_iter().filter_map(Slot::waker), at_hand);
    }
}
impl<T> Has<T> for Signal<T> {
    fn signal(&self) -> &Signal<T> {
        self
    }
}

impl<T> Sender<T> {
    pub fn subscribe(&self) -> Receiver<T> {
        Receiver::of(self.shared.clone())
    }

    pub fn send_replace(&self, value: T) -> T {
        self.send_catching(value, at_hand)
    }

    pub fn send_catching(&self, value: T, caught: impl FnMut(Payload)) -> T {
        self.shared.send_catching(value, caught)
    }
}
impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        lock(&self.shared.0).senders += 1;

        Self {
            shared: self.shared.clone(),
        }
    }
}
impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.shared.close();
    }
}

impl<T, All: Has<T>> Receiver<T, All> {
    pub fn of(shared: Arc<All>) -> Self {
        let seen = shared.signal().borrow().state.revision;

        Self {
            shared,
            value: PhantomData,
            seen,
            slot: None,
        }
    }

    #[cfg(any(aktor_threads, feature = "bevy"))]
    pub fn borrow(&self) -> Ref<'_, T> {
        self.shared.signal().borrow()
    }

    pub fn borrow_and_update(&mut self) -> Ref<'_, T> {
        let state = lock(&self.shared.signal().0);
        self.seen = state.revision;

        Ref { state }
    }

    pub fn changed(&mut self) -> impl Future<Output = Result<(), ()>> + '_ {
        poll_fn(|cx| self.poll_changed(cx))
    }

    #[cfg(any(aktor_threads, feature = "bevy", aktor_browser_local))]
    pub async fn wait_for(&mut self, matches: fn(&T) -> bool) -> Result<(), ()> {
        while !matches(&self.borrow_and_update()) {
            self.changed().await?;
        }
        Ok(())
    }

    pub(crate) fn poll_changed(&mut self, cx: &Context<'_>) -> Poll<Result<(), ()>> {
        let mut clone = None;

        loop {
            let mut state = lock(&self.shared.signal().0);
            if self.seen != state.revision {
                self.seen = state.revision;
                return Poll::Ready(Ok(()));
            }
            if state.senders == 0 {
                return Poll::Ready(Err(()));
            }

            let revision = state.revision;
            let ours = match self.slot {
                Some((at_revision, at)) if at_revision == revision => state.waiting.get_mut(at),
                Some(_) | None => None,
            };
            if let Some(Slot::Waiting(waiting)) = &ours
                && waiting.is(cx.waker())
            {
                return Poll::Pending;
            }

            // Cloning or dropping a waker runs somebody else's code, so never do that under our lock.
            let Some(waker) = clone.take() else {
                drop(state);
                clone = Some(Theirs::of(cx));
                continue;
            };

            let previous = match ours {
                Some(slot) => Some(core::mem::replace(slot, Slot::Waiting(waker))),
                None => {
                    self.slot = Some((revision, state.add(waker)));
                    None
                }
            };
            drop(state);
            drop(previous);
            return Poll::Pending;
        }
    }
}
impl<T, All: Has<T>> Clone for Receiver<T, All> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            value: PhantomData,
            seen: self.seen,
            slot: None,
        }
    }
}
impl<T, All: Has<T>> Drop for Receiver<T, All> {
    fn drop(&mut self) {
        let Some((revision, at)) = self.slot else {
            return;
        };

        let mut state = lock(&self.shared.signal().0);
        if state.revision != revision || state.senders == 0 {
            return;
        }

        let next = state.free.replace(at);
        let ours = state
            .waiting
            .get_mut(at)
            .map(|slot| core::mem::replace(slot, Slot::Free { next }));
        drop(state);
        drop(ours);
    }
}

impl<T> Deref for Ref<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.state.value
    }
}
