use super::*;
use core::{
    future::poll_fn,
    task::{Context, Poll},
};

impl Ready {
    pub fn wake(self) {
        if let Some(waker) = self.0 {
            waker.wake();
        }
    }
}

impl<M> Queue<M> {
    /// Something the owner has to see changed, it gets another look.
    fn wake(&self) {
        let waiting = self.entries.lock().waiting.take();

        Ready(waiting).wake();
    }

    /// Like `wake`, and the owner hears it even while a call runs.
    fn nudge(&self) {
        let (waiting, watching) = {
            let mut entries = self.entries.lock();

            entries.nudged = true;
            (entries.waiting.take(), entries.watching.take())
        };

        Ready(waiting).wake();
        Ready(watching).wake();
    }

    #[cfg(aktor_dedicated)]
    pub fn retire(&self) {
        let waiting = {
            let mut entries = self.entries.lock();

            entries.receiving = false;
            entries.waiting.take()
        };

        self.permits.close();
        Ready(waiting).wake();
    }
}

impl<M> Default for Messages<M> {
    fn default() -> Self {
        Self {
            slots: VecDeque::new(),
            latest: HashMap::new(),
            front: 0,
            holes: 0,
        }
    }
}
impl<M> Messages<M> {
    fn push(&mut self, message: M, slot: Slot) {
        if let Slot::Latest(id) = slot {
            let position = self.front.wrapping_add(self.slots.len());
            self.latest.insert(id, position);
        }
        self.slots.push_back(Some((message, slot)));
    }

    fn cancel(&mut self, id: usize) -> Option<(M, Slot)> {
        let position = self.latest.remove(&id)?;
        let message = self.slots[position.wrapping_sub(self.front)].take();
        self.holes += 1;
        self.trim();
        message
    }

    fn pop(&mut self) -> Option<(M, Slot)> {
        let (message, slot) = self.slots.pop_front()??;
        self.front = self.front.wrapping_add(1);

        if let Slot::Latest(id) = slot {
            self.latest.remove(&id);
        }
        if self.holes != 0 {
            self.trim();
        }

        Some((message, slot))
    }

    fn trim(&mut self) {
        while let Some(None) = self.slots.front() {
            self.slots.pop_front();
            self.front = self.front.wrapping_add(1);
            self.holes -= 1;
        }
        while let Some(None) = self.slots.back() {
            self.slots.pop_back();
            self.holes -= 1;
        }

        if self.holes > self.slots.len() - self.holes {
            self.slots.retain(Option::is_some);
            for (index, entry) in self.slots.iter().enumerate() {
                if let Some((_, Slot::Latest(id))) = entry {
                    self.latest.insert(*id, self.front.wrapping_add(index));
                }
            }
            self.holes = 0;
        }
    }
}

impl Permit<'_> {
    /// `stop` is the actor's phase, read under the queue lock next to the push.
    pub fn commit<M>(
        self,
        sender: &Sender<M>,
        message: M,
        stop: &StopFlag,
    ) -> Result<Ready, (Self, M)> {
        let closed = || sender.0.permits.is_closed() || stop.is_stopping();
        let ready = match sender.commit(message, Slot::Call, closed) {
            Ok(ready) => ready,
            Err(message) => return Err((self, message)),
        };

        match self {
            Self::Borrowed(permit) => permit.forget(),
            Self::Owned(permit) => permit.forget(),
        }
        Ok(ready)
    }
}

impl<M> Sender<M> {
    pub fn cancel_service(&self, id: usize) {
        let message = self.0.entries.lock().messages.cancel(id);

        drop(message);
    }

    /// The owner can reschedule a service while draining after admission closed.
    pub fn commit_service(&self, message: M, draining: bool) -> Result<Ready, M> {
        self.commit(message, Slot::Interval, || {
            !draining && self.0.permits.is_closed()
        })
    }

    pub fn commit_latest(&self, message: M, id: usize, draining: bool) -> Result<Ready, M> {
        self.commit(message, Slot::Latest(id), || {
            !draining && self.0.permits.is_closed()
        })
    }

    /// `closed` runs under the queue lock. A close can still flip right after it, but whatever saw
    /// the close takes this lock before it looks at the queue, so the push counts as before the close.
    fn commit(&self, message: M, slot: Slot, closed: impl FnOnce() -> bool) -> Result<Ready, M> {
        let mut entries = self.0.entries.lock();

        if !entries.receiving || closed() {
            return Err(message);
        }

        entries.messages.push(message, slot);
        Ok(Ready(entries.waiting.take()))
    }

    pub async fn reserve(&self) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.0.permits.clone().acquire_owned().await
    }

    pub fn try_reserve(&self) -> Result<SemaphorePermit<'_>, tokio::sync::TryAcquireError> {
        self.0.permits.try_acquire()
    }

    #[cfg(aktor_dedicated)]
    pub fn is_closed(&self) -> bool {
        self.0.permits.is_closed()
    }

    #[cfg(aktor_dedicated)]
    pub fn capacity(&self) -> usize {
        self.0.permits.available_permits()
    }

    /// The owner takes another look at its stop and force, also in the middle of a call.
    pub fn nudge(&self) {
        self.0.nudge();
    }
}
impl<M> Drop for Sender<M> {
    fn drop(&mut self) {
        self.0.senders_closed.store(true, Ordering::Release);
        self.0.wake();
    }
}

impl<M> Receiver<M> {
    #[cfg(aktor_dedicated)]
    pub(crate) fn retirer(&self) -> impl Fn() + 'static
    where
        M: 'static,
    {
        let queue = self.0.clone();
        move || queue.retire()
    }

    #[cfg(test)]
    pub async fn recv(&mut self) -> Option<M> {
        #[cfg(feature = "tokio")]
        tokio::task::coop::consume_budget().await;

        poll_fn(|cx| {
            loop {
                return match self.poll_next(cx) {
                    Poll::Ready(Received::Message(message)) => Poll::Ready(Some(message)),
                    Poll::Ready(Received::Closed) => Poll::Ready(None),
                    Poll::Ready(Received::Nudged) => continue,
                    Poll::Pending => Poll::Pending,
                };
            }
        })
        .await
    }

    /// The next message, or a nudge to look at the stop and force again.
    pub async fn next(&mut self) -> Received<M> {
        #[cfg(feature = "tokio")]
        tokio::task::coop::consume_budget().await;

        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Pops a message or registers the owner, under one lock. A sender that closes after the
    /// check takes the waker under the same lock, so the owner can't miss it.
    fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Received<M>> {
        let result = {
            let mut entries = self.0.entries.lock();

            // A nudge goes before the queue. A force that lands while the owner was on its way
            // here gets seen before another call starts, instead of cutting it after one poll.
            if entries.nudged {
                entries.nudged = false;
                drop(entries);

                return Poll::Ready(Received::Nudged);
            }

            match self.pop(&mut entries) {
                Err(mpsc::error::TryRecvError::Empty) => {
                    let previous = match &entries.waiting {
                        Some(waiting) if waiting.will_wake(cx.waker()) => None,
                        Some(_) | None => entries.waiting.replace(cx.waker().clone()),
                    };

                    drop(entries);
                    drop(previous);

                    #[cfg(test)]
                    tests::after_empty();

                    return Poll::Pending;
                }
                result => result,
            }
        };

        Poll::Ready(match result {
            Ok(entry) => Received::Message(self.counted(entry)),
            Err(mpsc::error::TryRecvError::Disconnected) => Received::Closed,
            Err(mpsc::error::TryRecvError::Empty) => Received::Nudged,
        })
    }

    /// Ready on a nudge. Waits next to a running call, so new messages don't wake it.
    pub fn poll_nudge(&self, cx: &mut Context<'_>) -> Poll<()> {
        let previous = {
            let mut entries = self.0.entries.lock();

            if entries.nudged {
                entries.nudged = false;
                return Poll::Ready(());
            }

            match &entries.watching {
                Some(watching) if watching.will_wake(cx.waker()) => None,
                Some(_) | None => entries.watching.replace(cx.waker().clone()),
            }
        };

        drop(previous);
        Poll::Pending
    }

    fn pop(&self, entries: &mut Entries<M>) -> Result<(M, Slot), mpsc::error::TryRecvError> {
        if !entries.receiving {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else if let Some(entry) = entries.messages.pop() {
            Ok(entry)
        } else if self.0.permits.is_closed() || self.0.senders_closed.load(Ordering::Acquire) {
            // The owner's last look. Nothing may land after it, it would never run.
            entries.receiving = false;
            Err(mpsc::error::TryRecvError::Disconnected)
        } else {
            Err(mpsc::error::TryRecvError::Empty)
        }
    }

    /// A counted message gives its queue slot back once it's out.
    fn counted(&self, (entry, slot): (M, Slot)) -> M {
        if matches!(slot, Slot::Call) {
            self.0.permits.add_permits(1);
        }

        entry
    }

    #[cfg(test)]
    pub fn try_recv(&self) -> Result<M, mpsc::error::TryRecvError> {
        let result = self.pop(&mut self.0.entries.lock());

        #[cfg(test)]
        if result.is_err() {
            tests::after_empty();
        }

        result.map(|entry| self.counted(entry))
    }

    pub(crate) fn take_queued(&mut self) -> VecDeque<M> {
        let messages = {
            let mut entries = self.0.entries.lock();
            entries.receiving = false;
            std::mem::take(&mut entries.messages)
        };

        let counted = messages
            .slots
            .iter()
            .flatten()
            .filter(|(_, slot)| matches!(slot, Slot::Call))
            .count();
        self.0.permits.add_permits(counted);
        messages
            .slots
            .into_iter()
            .flatten()
            .map(|(message, _)| message)
            .collect()
    }

    pub fn close(&mut self) {
        self.0.permits.close();
        self.0.wake();
    }
}
impl<M> Drop for Receiver<M> {
    fn drop(&mut self) {
        self.close();

        drop(self.take_queued());
    }
}

pub fn channel<M>(permits: Arc<Semaphore>) -> (Sender<M>, Receiver<M>) {
    let queue = Arc::new(Queue {
        entries: Mutex::new(Entries {
            receiving: true,
            messages: Messages::default(),
            waiting: None,
            nudged: false,
            watching: None,
        }),
        permits,
        senders_closed: AtomicBool::new(false),
    });

    (Sender(queue.clone()), Receiver(queue))
}

#[cfg(test)]
mod tests {
    use er::*;
    std::thread_local! {
        static EMPTY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    }

    pub fn after_empty() {
        let action = EMPTY.with(|empty| empty.borrow_mut().take());

        if let Some(action) = action {
            action();
        }
    }

    #[test]
    fn cancelled_slots() {
        let (sender, receiver) = super::channel(super::Arc::new(super::Semaphore::new(1)));

        sender.commit_service(0, false).unwrap().wake();
        for id in 1..=8 {
            sender.commit_latest(id, id, false).unwrap().wake();
        }
        sender.commit_service(9, false).unwrap().wake();

        for id in 2..=7 {
            sender.cancel_service(id);
        }
        assert_eq!(receiver.0.entries.lock().messages.slots.len(), 4);

        sender.cancel_service(8);
        sender.cancel_service(1);
        assert_eq!(receiver.try_recv(), Ok(0));
        assert_eq!(receiver.0.entries.lock().messages.slots.len(), 1);
        assert_eq!(receiver.try_recv(), Ok(9));
    }

    #[test]
    fn cancel_drops_after_unlock() {
        struct Check<'a> {
            queue: std::sync::Weak<super::Queue<Check<'a>>>,
            dropped: &'a std::cell::Cell<bool>,
        }
        impl Drop for Check<'_> {
            fn drop(&mut self) {
                assert!(self.queue.upgrade().unwrap().entries.try_lock().is_some());
                self.dropped.set(true);
            }
        }

        let dropped = std::cell::Cell::new(false);
        let (sender, _receiver) = super::channel(super::Arc::new(super::Semaphore::new(1)));
        let message = Check {
            queue: super::Arc::downgrade(&sender.0),
            dropped: &dropped,
        };

        sender.commit_latest(message, 1, false).ok().unwrap().wake();
        sender.cancel_service(1);
        assert!(dropped.get());
    }

    #[tokio::test]
    async fn final_input() -> ErTest {
        let (sender, mut receiver) = super::channel(super::Arc::new(super::Semaphore::new(1)));

        EMPTY.with(|empty| {
            *empty.borrow_mut() = Some(Box::new(move || {
                let permit = super::Permit::Borrowed(sender.try_reserve().unwrap());
                let stop = crate::stopping::StopFlag::default();
                let Ok(ready) = permit.commit(&sender, 85, &stop) else {
                    panic!("queue closed");
                };
                ready.wake();
            }));
        });

        assert_eq!(receiver.recv().await, Some(85));
        assert_eq!(receiver.recv().await, None);

        Ok(())
    }
}
