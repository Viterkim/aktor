use super::*;
use crate::{message::consumed, waker};
use core::{
    future::poll_fn,
    task::{Context, Poll},
};

impl Ready {
    pub fn wake(self) {
        if !self.cancelled
            && let Some(wake) = self.owner
        {
            wake.wake_by_ref();
        }
    }
}

fn wake_with<M>(caller: Option<Waker>, message: M) -> M {
    match caller {
        Some(waker) => crate::panic::keep_during(message, || waker.wake()).0,
        None => message,
    }
}

impl<M> Queue<M> {
    // Taking the last message leaves a waker for the next receive. If a sender
    // clears prepared first, the owner must check the queue. Otherwise the sender has to wake it.
    fn take_prepared(&self) -> bool {
        self.prepared.load(Ordering::Acquire) && self.prepared.swap(false, Ordering::AcqRel)
    }

    fn take_waiting(&self, entries: &mut Entries<M>) -> Ready {
        Ready {
            owner: entries.waiting.take(),
            cancelled: self.take_prepared(),
        }
    }

    fn wake(&self) {
        let waiting = self.take_waiting(&mut lock(&self.entries));

        waiting.wake();
    }

    fn nudge(&self) {
        let (waiting, watching) = {
            let mut entries = lock(&self.entries);

            entries.nudged = true;
            (self.take_waiting(&mut entries), entries.watching.take())
        };

        let mut failure = None;
        Failure::catch(&mut failure, || waiting.wake());
        if let Some(wake) = watching {
            Failure::catch(&mut failure, || wake.wake());
        }
        if let Some(failure) = failure {
            failure.resume();
        }
    }

    fn close(&self, retire: bool) {
        let (waiting, callers) = {
            let mut entries = lock(&self.entries);
            self.admission
                .receiver_closed
                .store(true, Ordering::Release);
            if retire {
                entries.receiving = false;
            }

            (
                self.take_waiting(&mut entries),
                core::mem::take(&mut entries.callers),
            )
        };

        let mut failure = None;
        Failure::catch(&mut failure, || waiting.wake());
        Failure::catch(&mut failure, || wake_callers(callers));
        if let Some(failure) = failure {
            failure.resume();
        }
    }
}

fn wake_callers(callers: VecDeque<(u128, Option<Waker>)>) {
    let mut failure = None;
    for wake in callers.into_iter().filter_map(|(_, wake)| wake) {
        Failure::catch(&mut failure, || wake.wake());
    }

    if let Some(failure) = failure {
        failure.resume();
    }
}

impl<M> Entries<M> {
    fn caller(&self, ticket: u128) -> Option<usize> {
        if self.callers.back()?.0 == ticket {
            return Some(self.callers.len() - 1);
        }

        self.callers
            .binary_search_by_key(&ticket, |(ticket, _)| *ticket)
            .ok()
    }

    // Closing drains the waiting line. Earlier grants still belong to their callers.
    fn release(&mut self) -> Option<Waker> {
        if let Some((ticket, wake)) = self.callers.pop_front() {
            self.granted = ticket;
            return wake;
        }

        self.places += 1;
        None
    }
}

impl<M> Waiting<M> {
    pub fn is_closed(&self) -> bool {
        self.sender.admission.is_closed()
    }

    pub fn poll(&mut self, cx: &Context<'_>, first: bool) -> Poll<bool> {
        let mut wake = first.then(|| cx.waker().clone());
        let queue = &self.sender.sender.0;
        let mut entries = loop {
            let mut entries = lock(&queue.entries);
            if !entries.receiving || queue.admission.is_closed() {
                return Poll::Ready(false);
            }

            if self.ticket <= entries.granted {
                break entries;
            }

            let Some(index) = entries.caller(self.ticket) else {
                break entries;
            };
            let waiting = &mut entries.callers[index].1;
            if let Some(wake) = wake {
                let previous = waiting.replace(wake);
                drop(entries);
                drop(previous);
                return Poll::Pending;
            }
            if let Some(old) = waiting
                && waker::same(old, cx.waker())
            {
                return Poll::Pending;
            }
            drop(entries);

            wake = Some(cx.waker().clone());
        };

        let message = self.message.take().unwrap_or_else(|| consumed());
        entries.messages.push_back((message, Slot::Call));
        let ready = queue.take_waiting(&mut entries);
        drop(entries);
        ready.wake();
        Poll::Ready(true)
    }
}

impl<M> Drop for Waiting<M> {
    fn drop(&mut self) {
        let Some(message) = self.message.take() else {
            return;
        };

        let queue = &self.sender.sender.0;
        let mut entries = lock(&queue.entries);
        let (caller, next) = if self.ticket <= entries.granted {
            (None, entries.release())
        } else {
            let caller = entries
                .caller(self.ticket)
                .and_then(|i| entries.callers.remove(i));
            (caller.map(|(_, wake)| wake), None)
        };
        drop(entries);

        let mut failure = None;
        if let Some(wake) = next {
            Failure::catch(&mut failure, || wake.wake());
        }
        Failure::catch(&mut failure, || drop(caller));
        Failure::catch(&mut failure, || drop(message));

        if let Some(failure) = failure {
            if !std::thread::panicking() {
                failure.resume();
            }

            if let Some(owner) = self.sender.admission.owner.get() {
                owner.unwinding(Box::new(failure), None);
            } else {
                crate::panic::dispose_secondary(Box::new(failure));
            }
        }
    }
}

type Refused<M> = (Arc<HandleInner<M>>, M);

impl<M> Sender<M> {
    pub fn send(sender: Arc<HandleInner<M>>, message: M) -> Result<Option<Waiting<M>>, Refused<M>> {
        let queue = &sender.sender.0;
        let mut entries = lock(&queue.entries);
        if !entries.receiving || queue.admission.is_closed() {
            drop(entries);
            return Err((sender, message));
        }

        if entries.places == 0 {
            let ticket = entries
                .callers
                .back()
                .map_or(entries.granted, |(last, _)| *last)
                + 1;
            entries.callers.push_back((ticket, None));
            drop(entries);

            return Ok(Some(Waiting {
                sender,
                ticket,
                message: Some(message),
            }));
        }

        entries.places -= 1;
        entries.messages.push_back((message, Slot::Call));
        let ready = queue.take_waiting(&mut entries);
        drop(entries);
        ready.wake();
        Ok(None)
    }

    pub fn commit_pushed(
        &self,
        message: M,
        admission: &Admission,
    ) -> Result<(Ready, Option<Stuck>), M> {
        let mut entries = lock(&self.0.entries);
        if !entries.receiving || admission.is_closed() {
            return Err(message);
        }

        entries.messages.push_back((message, Slot::Pushed));
        let waiting = entries.messages.len() - entries.services;
        let mut stuck = None;
        if piled_up(waiting, self.0.capacity)
            && let Some(owner) = admission.owner.get()
        {
            stuck = entries
                .watch
                .pushed_shared(waiting, owner.kill.grace(), &self.0.completed);
            if stuck.is_some() {
                entries.receiving = false;
            }
        }

        Ok((self.0.take_waiting(&mut entries), stuck))
    }

    pub fn commit_service(&self, message: M, draining: bool) -> Result<Ready, M> {
        let mut entries = lock(&self.0.entries);
        if !entries.receiving || (!draining && self.0.admission.is_closed()) {
            return Err(message);
        }

        entries.messages.push_back((message, Slot::Service));
        entries.services += 1;
        Ok(self.0.take_waiting(&mut entries))
    }

    #[cfg(aktor_dedicated)]
    pub fn is_closed(&self) -> bool {
        self.0.admission.is_closed()
    }

    #[cfg(aktor_dedicated)]
    pub fn capacity(&self) -> usize {
        lock(&self.0.entries).places
    }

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
    pub fn is_receiving(&self) -> bool {
        lock(&self.queue.entries).receiving
    }

    pub fn finished(&self) {
        self.queue.completed.store(true, Ordering::Release);
    }

    #[cfg(aktor_dedicated)]
    pub(crate) fn retirer(&self) -> impl Fn() + 'static
    where
        M: 'static,
    {
        let queue = self.queue.clone();
        move || queue.close(true)
    }

    #[cfg(test)]
    pub async fn recv(&mut self) -> Option<M> {
        #[cfg(feature = "tokio")]
        tokio::task::coop::consume_budget().await;

        poll_fn(|cx| {
            loop {
                return match self.poll_next(cx, |_| None) {
                    Poll::Ready(Received::Message(message)) => Poll::Ready(Some(message)),
                    Poll::Ready(Received::Closed) => Poll::Ready(None),
                    Poll::Ready(Received::Nudged) => continue,
                    Poll::Pending => Poll::Pending,
                };
            }
        })
        .await
    }

    pub async fn next(&mut self) -> Received<M>
    where
        M: crate::serve::Mail,
    {
        #[cfg(feature = "tokio")]
        tokio::task::coop::consume_budget().await;

        poll_fn(|cx| self.poll_next(cx, |message| Some(message.operation()))).await
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        operation: impl FnOnce(&M) -> Option<AktorOperation>,
    ) -> Poll<Received<M>> {
        let prepared = self.queue.take_prepared();
        if self
            .wake
            .as_ref()
            .is_none_or(|wake| !waker::same(wake, cx.waker()))
        {
            self.wake = Some(Arc::new(cx.waker().clone()));
        } else if prepared
            && self.queue.completed.load(Ordering::Acquire)
            && !self.queue.admission.is_closed()
            && !self.queue.senders_closed.load(Ordering::Acquire)
        {
            return Poll::Pending;
        }

        let mut entries = lock(&self.queue.entries);

        // Check nudges before the queue so a pending force stops the next call from starting.
        if entries.nudged {
            entries.nudged = false;
            return Poll::Ready(Received::Nudged);
        }

        match self.pop(&mut entries) {
            Ok((message, caller)) => {
                if entries.messages.is_empty() && entries.waiting.is_none() {
                    entries.waiting = self.wake.clone();
                    self.queue.prepared.store(true, Ordering::Relaxed);
                }

                entries.watch.refresh(&self.queue.completed);
                entries.watch.running = operation(&message);
                drop(entries);
                Poll::Ready(Received::Message(wake_with(caller, message)))
            }
            Err(mpsc::error::TryRecvError::Disconnected) => {
                entries.watch.running = None;
                let previous = entries.waiting.take();
                drop(entries);
                drop(previous);
                Poll::Ready(Received::Closed)
            }
            Err(mpsc::error::TryRecvError::Empty) => {
                entries.watch.running = None;
                let previous = core::mem::replace(&mut entries.waiting, self.wake.clone());
                drop(entries);
                drop(previous);

                #[cfg(test)]
                tests::after_empty();

                Poll::Pending
            }
        }
    }

    pub fn poll_nudge(&self, cx: &mut Context<'_>) -> Poll<()> {
        let wake = cx.waker().clone();
        let previous = {
            let mut entries = lock(&self.queue.entries);

            if entries.nudged {
                entries.nudged = false;
                return Poll::Ready(());
            }

            entries.watching.replace(wake)
        };

        drop(previous);
        Poll::Pending
    }

    fn pop(
        &self,
        entries: &mut Entries<M>,
    ) -> Result<(M, Option<Waker>), mpsc::error::TryRecvError> {
        if !entries.receiving {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else if let Some((message, slot)) = entries.messages.pop_front() {
            let ready = match slot {
                Slot::Call => entries.release(),
                Slot::Service => {
                    entries.services -= 1;
                    None
                }
                Slot::Pushed => None,
            };
            Ok((message, ready))
        } else if self.queue.admission.is_closed()
            || self.queue.senders_closed.load(Ordering::Acquire)
        {
            // The owner's last look. Nothing may land after it, it would never run.
            entries.receiving = false;
            Err(mpsc::error::TryRecvError::Disconnected)
        } else {
            Err(mpsc::error::TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    pub fn try_recv(&self) -> Result<M, mpsc::error::TryRecvError> {
        let result = self.pop(&mut lock(&self.queue.entries));

        if result.is_err() {
            tests::after_empty();
        }

        result.map(|(entry, caller)| wake_with(caller, entry))
    }

    pub(crate) fn take_queued(&mut self) -> VecDeque<M> {
        let messages = {
            let mut entries = lock(&self.queue.entries);
            entries.receiving = false;
            core::mem::take(&mut entries.messages)
        };

        let mut places = 0;
        let queued = messages
            .into_iter()
            .map(|(message, slot)| {
                if let Slot::Call = slot {
                    places += 1;
                }
                message
            })
            .collect();

        if places > 0 {
            lock(&self.queue.entries).places += places;
        }
        queued
    }

    pub fn close(&mut self) {
        self.queue.close(false);
        self.wake = None;
    }
}
impl<M> Drop for Receiver<M> {
    fn drop(&mut self) {
        self.close();

        drop(self.take_queued());
    }
}

pub fn channel<M: Send + 'static>(capacity: usize) -> (Sender<M>, Receiver<M>, Arc<Admission>) {
    let queue = Arc::new_cyclic(|weak: &std::sync::Weak<Queue<M>>| {
        let weak = weak.clone();
        let admission = Arc::new(Admission::new(move || {
            if let Some(queue) = weak.upgrade() {
                let callers = core::mem::take(&mut lock(&queue.entries).callers);
                wake_callers(callers);
            }
        }));

        Queue {
            entries: Mutex::new(Entries {
                receiving: true,
                places: capacity,
                granted: 0,
                callers: VecDeque::new(),
                messages: VecDeque::new(),
                services: 0,
                watch: Default::default(),
                waiting: None,
                nudged: false,
                watching: None,
            }),
            capacity,
            admission,
            completed: false.into(),
            prepared: AtomicBool::new(false),
            senders_closed: AtomicBool::new(false),
        }
    });

    (
        Sender(queue.clone()),
        Receiver {
            queue: queue.clone(),
            wake: None,
        },
        queue.admission.clone(),
    )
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

    #[tokio::test]
    async fn final_input() -> ErTest {
        let (sender, mut mailbox) = crate::queue::channel(1)?;

        EMPTY.with(|empty| {
            *empty.borrow_mut() = Some(Box::new(move || {
                assert!(matches!(super::Sender::send(sender, 85), Ok(None)));
            }));
        });

        assert_eq!(mailbox.receiver.recv().await, Some(85));
        assert_eq!(mailbox.receiver.recv().await, None);

        Ok(())
    }
}
