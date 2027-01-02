use super::*;
use crate::{
    AktorFailureInput, AktorInstant, AktorPhase,
    owner_tasks::JobOwner,
    panic::{catch, dispose_secondary},
    report::SHUTDOWN_CUT,
    room::trim_queue,
};
#[cfg(test)]
use core::future::poll_fn;
use core::task::{Context, Poll, ready};
use er::*;

impl Ready {
    pub fn wake(self, admission: &Admission) {
        if !self.skip_wake
            && let Some(wake) = self.owner
        {
            wake.wake_by_ref(|payload| admission.caught(payload));
        }
    }
}

impl<M> Queue<M> {
    // If the sender clears `prepared` first, the owner will check the queue again.
    // Otherwise the sender must wake the owner.
    fn take_prepared(&self) -> bool {
        self.prepared.load(Ordering::Acquire) && self.prepared.swap(false, Ordering::AcqRel)
    }

    fn take_waiting(&self, entries: &mut Entries<M>) -> Ready {
        Ready {
            owner: entries.receiver_waker.take(),
            skip_wake: self.take_prepared(),
        }
    }

    fn report_pushes(&self, owner: &JobOwner)
    where
        M: Mail,
    {
        let pushes = lock(&self.entries).pushes_never_ran();
        if let Some(pushes) = pushes {
            owner
                .kill
                .fail(pushes.failure(owner.source(AktorPhase::Runner)));
        }
    }

    fn take_queued(&self) -> VecDeque<M> {
        let (messages, waiting, nudge_waker) = {
            let mut entries = lock(&self.entries);
            entries.receiving = false;
            (
                core::mem::take(&mut entries.messages),
                core::mem::take(&mut entries.waiting_calls),
                entries.nudge_waker.take(),
            )
        };
        drop(nudge_waker);

        let mut available = 0;
        let queued = messages.into_iter().map(|(message, slot)| {
            if let Slot::Call(_) = slot {
                available += 1;
            }
            message
        });
        let queued = queued
            .chain(waiting.into_iter().map(|(_, message)| message))
            .collect();

        if available > 0 {
            lock(&self.entries).available += available;
        }
        queued
    }

    #[cold]
    fn close_if_stuck(&self, owner: &JobOwner, done: u32) -> Option<Stuck> {
        let grace = owner.kill.grace()?;
        // Reading the clock can trap on the browser's audio thread. Do it outside the lock.
        let now = AktorInstant::now();

        let mut entries = lock(&self.entries);
        if !entries.receiving {
            return None;
        }
        let waiting = entries.piled_up(self.capacity)?;

        if entries.watch.done(&self.completed) != done {
            return None;
        }

        let stuck = entries.watch.pushed(waiting, grace, &now);
        entries.receiving = stuck.is_none();
        stuck
    }
}

impl<M> Entries<M> {
    fn piled_up(&self, capacity: usize) -> Option<usize> {
        let waiting = self.messages.len() - self.services;

        piled_up(waiting, capacity).then_some(waiting)
    }

    fn enqueue(&mut self, message: M) -> u64 {
        self.last_call += 1;
        let call = self.last_call;

        if self.available == 0 {
            self.waiting_calls.push_back((call, message));
        } else {
            self.available -= 1;
            self.messages.push_back((message, Slot::Call(call)));
        }
        call
    }

    fn withdraw(&mut self, call: u64) -> Option<M> {
        let waiting = self
            .waiting_calls
            .binary_search_by_key(&call, |(waiting, _)| *waiting);
        if let Ok(at) = waiting {
            return self.waiting_calls.remove(at).map(|(_, message)| message);
        }

        let at = self.messages.iter().position(|(_, slot)| match slot {
            Slot::Call(queued) => *queued == call,
            Slot::Pushed | Slot::Service => false,
        })?;
        let (message, _) = self.messages.remove(at)?;
        self.release_slot();
        Some(message)
    }

    fn release_slot(&mut self) {
        match self.waiting_calls.pop_front() {
            Some((call, message)) => {
                self.messages.push_back((message, Slot::Call(call)));
                trim_queue(&mut self.waiting_calls);
            }
            None => self.available += 1,
        }
    }
}

impl<M: Mail> Entries<M> {
    fn pushes_never_ran(&mut self) -> Option<PushesNeverRan> {
        if core::mem::replace(&mut self.pushes_reported, true) {
            return None;
        }

        let pushed = self
            .messages
            .iter()
            .filter_map(|(message, slot)| match slot {
                Slot::Pushed => Some(message.operation()),
                Slot::Call(_) | Slot::Service => None,
            });
        PushesNeverRan::of(pushed)
    }
}

impl<M: Mail> Queued<M> {
    pub fn answered(&mut self) {
        self.answered = true;
    }

    pub fn withdraw(&self) {
        let queue = &self.handle.sender.0;
        let withdrawn = lock(&queue.entries).withdraw(self.call);
        if let Some(message) = withdrawn {
            discard(message, &queue.admission);
        }
    }
}
impl<M: Mail> Drop for Queued<M> {
    fn drop(&mut self) {
        if !self.answered {
            M::withdraw(self);
        }
    }
}

fn discard<M: Mail>(message: M, admission: &Admission) {
    if !std::thread::panicking() {
        return message.discard();
    }

    let caller = message.operation().caller;
    if let Err(payload) = catch(|| message.discard()) {
        match admission.owner.get() {
            Some(owner) => {
                owner.unwinding(payload, Some(caller));
            }
            None => dispose_secondary(payload),
        }
    }
}

type Refused<M> = (Arc<HandleInner<M>>, M);

impl<M> Sender<M> {
    pub fn send(handle: Arc<HandleInner<M>>, message: M) -> Result<Queued<M>, Refused<M>>
    where
        M: Mail,
    {
        let queue = &handle.sender.0;
        let mut entries = lock(&queue.entries);
        if !entries.receiving || queue.admission.is_closed() {
            drop(entries);
            return Err((handle, message));
        }

        let call = entries.enqueue(message);
        let ready = queue.take_waiting(&mut entries);
        drop(entries);
        ready.wake(&queue.admission);
        Ok(Queued {
            handle,
            call,
            answered: false,
        })
    }

    pub fn push(&self, message: M) -> Result<(), M> {
        let admission = &self.0.admission;
        let mut entries = lock(&self.0.entries);
        if !entries.receiving || admission.is_closed() {
            return Err(message);
        }

        entries.messages.push_back((message, Slot::Pushed));
        let piled_up = entries.piled_up(self.0.capacity).is_some();
        let done = piled_up.then(|| entries.watch.done(&self.0.completed));
        let ready = self.0.take_waiting(&mut entries);
        drop(entries);

        if let Some(done) = done
            && let Some(owner) = admission.owner.get()
            && let Some(stuck) = self.0.close_if_stuck(owner, done)
        {
            let failure = er_new!(owner.source(AktorPhase::Runner), stuck);
            owner.kill.record_loss(
                AktorFailureInput::from_tree(failure),
                false,
                Some(&admission.lost),
                |_| {},
            );
            self.nudge();
        }

        ready.wake(admission);
        Ok(())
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

    #[cfg(all(aktor_remote, aktor_dedicated))]
    pub fn withdraw_service(&self, matches: impl Fn(&M) -> bool) -> Option<M> {
        let mut entries = lock(&self.0.entries);

        let index = entries
            .messages
            .iter()
            .position(|(message, slot)| match slot {
                Slot::Service => matches(message),
                Slot::Call(_) | Slot::Pushed => false,
            })?;
        let (message, _) = entries.messages.remove(index)?;

        entries.services -= 1;
        Some(message)
    }

    #[cfg(aktor_threads)]
    pub fn capacity(&self) -> usize {
        lock(&self.0.entries).available
    }

    pub fn nudge(&self) {
        let (waiting, nudge_waker) = {
            let mut entries = lock(&self.0.entries);

            entries.nudged = true;
            (
                self.0.take_waiting(&mut entries),
                entries.nudge_waker.take(),
            )
        };

        waiting.wake(&self.0.admission);
        nudge_waker.wake(|payload| self.0.admission.caught(payload));
    }

    pub fn abandon(&self, owner: &JobOwner)
    where
        M: Mail,
    {
        let running = {
            let mut entries = lock(&self.0.entries);
            entries.receiving = false;
            let done = self.0.completed.load(Ordering::Acquire);
            entries.watch.running.filter(|_| !done)
        };

        if let Some(running) = running {
            let source = owner.source(running.phase());
            let failure = er_new!(source, SHUTDOWN_CUT);
            owner.kill.record_loss(
                AktorFailureInput::from_tree(failure),
                false,
                Some(&self.0.admission.lost),
                |_| {},
            );
        }
        self.0.report_pushes(owner);
    }

    #[cfg(aktor_browser_threads)]
    pub fn running(&self) -> Option<AktorOperation>
    where
        M: Mail,
    {
        lock(&self.0.running).as_ref().map(Mail::operation)
    }

    #[cfg(aktor_browser_threads)]
    pub fn orphans(&self, owner: &JobOwner) -> impl Iterator<Item = M>
    where
        M: Mail,
    {
        self.0.report_pushes(owner);
        let running = lock(&self.0.running).take();
        running.into_iter().chain(self.0.take_queued())
    }
}
#[cfg(aktor_browser_threads)]
impl<M> Drop for InCall<M> {
    fn drop(&mut self) {
        let twin = lock(&self.0.running).take();
        drop(twin);
    }
}
impl<M> Drop for Sender<M> {
    fn drop(&mut self) {
        self.0.senders_closed.store(true, Ordering::Release);
        let waiting = self.0.take_waiting(&mut lock(&self.0.entries));
        waiting.wake(&self.0.admission);
    }
}

impl<M> Receiver<M> {
    pub fn is_receiving(&self) -> bool {
        lock(&self.queue.entries).receiving
    }

    pub fn finished(&self) {
        self.queue.completed.store(true, Ordering::Release);
    }

    #[cfg(test)]
    pub async fn recv(&mut self) -> Option<M> {
        #[cfg(aktor_tokio)]
        tokio::task::coop::consume_budget().await;

        poll_fn(|cx| {
            loop {
                match ready!(self.poll_next(cx, |_| None)) {
                    Received::Message(message) => return Poll::Ready(Some(message)),
                    Received::Closed => return Poll::Ready(None),
                    Received::Nudged => continue,
                }
            }
        })
        .await
    }

    pub fn poll_mail(&mut self, cx: &mut Context<'_>) -> Poll<Received<M>>
    where
        M: Mail,
    {
        #[cfg(aktor_tokio)]
        let budget = ready!(tokio::task::coop::poll_proceed(cx));

        let received = ready!(self.poll_next(cx, |message| Some(message.operation())));

        #[cfg(aktor_tokio)]
        budget.made_progress();
        Poll::Ready(received)
    }

    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        operation: impl FnOnce(&M) -> Option<AktorOperation>,
    ) -> Poll<Received<M>> {
        let prepared = self.queue.take_prepared();
        if self.wake.as_ref().is_none_or(|wake| !wake.is(cx.waker())) {
            self.wake = Some(Arc::new(StoredWaker::of(cx)));
        } else if prepared
            && self.queue.completed.load(Ordering::Acquire)
            && !self.queue.admission.is_closed()
            && !self.queue.senders_closed.load(Ordering::Acquire)
        {
            return Poll::Pending;
        }

        let mut entries = lock(&self.queue.entries);

        // Check before popping a message so the owner can see a forced shutdown first.
        if entries.nudged {
            entries.nudged = false;
            return Poll::Ready(Received::Nudged);
        }

        match self.pop(&mut entries) {
            Ok(message) => {
                if entries.messages.is_empty() && entries.receiver_waker.is_none() {
                    entries.receiver_waker = self.wake.clone();
                    self.queue.prepared.store(true, Ordering::Relaxed);
                }

                entries.watch.refresh(&self.queue.completed);
                entries.watch.running = operation(&message);
                drop(entries);
                Poll::Ready(Received::Message(message))
            }
            Err(mpsc::error::TryRecvError::Disconnected) => {
                entries.watch.running = None;
                let previous = entries.receiver_waker.take();
                drop(entries);
                drop(previous);
                Poll::Ready(Received::Closed)
            }
            Err(mpsc::error::TryRecvError::Empty) => {
                entries.watch.running = None;
                let previous = core::mem::replace(&mut entries.receiver_waker, self.wake.clone());
                drop(entries);
                drop(previous);

                #[cfg(test)]
                tests::after_empty();

                Poll::Pending
            }
        }
    }

    pub fn poll_nudge(&self, cx: &mut Context<'_>) -> Poll<()> {
        let wake = StoredWaker::of(cx);
        let previous = {
            let mut entries = lock(&self.queue.entries);

            if entries.nudged {
                entries.nudged = false;
                return Poll::Ready(());
            }

            entries.nudge_waker.replace(wake)
        };

        drop(previous);
        Poll::Pending
    }

    fn pop(&self, entries: &mut Entries<M>) -> Result<M, mpsc::error::TryRecvError> {
        if !entries.receiving {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else if let Some((message, slot)) = entries.messages.pop_front() {
            trim_queue(&mut entries.messages);
            match slot {
                Slot::Call(_) => entries.release_slot(),
                Slot::Service => entries.services -= 1,
                Slot::Pushed => {}
            }
            Ok(message)
        } else if self.queue.admission.is_closed()
            || self.queue.senders_closed.load(Ordering::Acquire)
        {
            // Reject new messages before releasing the lock. The owner won't check the queue again.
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

        result
    }

    pub fn take_queued(&mut self, owner: &JobOwner) -> VecDeque<M>
    where
        M: Mail,
    {
        self.queue.report_pushes(owner);
        self.queue.take_queued()
    }

    #[cfg(aktor_browser_threads)]
    pub fn running(&self, message: &M) -> InCall<M>
    where
        M: Mail,
    {
        *lock(&self.queue.running) = Some(message.twin());
        InCall(self.queue.clone())
    }

    pub fn close(&mut self) {
        let waiting = {
            let mut entries = lock(&self.queue.entries);
            self.queue
                .admission
                .receiver_closed
                .store(true, Ordering::Release);

            self.queue.take_waiting(&mut entries)
        };

        waiting.wake(&self.queue.admission);
        self.wake = None;
    }
}
impl<M> Drop for Receiver<M> {
    fn drop(&mut self) {
        self.close();

        drop(self.queue.take_queued());
    }
}

pub fn channel<M: Send + 'static>(capacity: usize) -> (Sender<M>, Receiver<M>, Arc<Admission>) {
    let queue = Arc::new(Queue {
        entries: Mutex::new(Entries {
            receiving: true,
            available: capacity,
            last_call: 0,
            waiting_calls: VecDeque::new(),
            messages: VecDeque::with_capacity(1),
            services: 0,
            watch: Default::default(),
            receiver_waker: None,
            nudged: false,
            nudge_waker: StoredWaker::default(),
            pushes_reported: false,
        }),
        capacity,
        admission: Arc::new(Admission::new()),
        completed: false.into(),
        prepared: AtomicBool::new(false),
        senders_closed: AtomicBool::new(false),
        #[cfg(aktor_browser_threads)]
        running: Mutex::new(None),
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
    use crate::message::detached;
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
        let (sender, mut mailbox) = crate::queue::channel(1);
        let message = detached(crate::AktorOperation::INTERVAL, async |_: &mut (), ()| {});

        EMPTY.with(|empty| {
            *empty.borrow_mut() = Some(Box::new(move || {
                let Ok(mut queued) = super::Sender::send(sender, message) else {
                    panic!("the empty mailbox rejected the final input");
                };
                queued.answered();
            }));
        });

        assert!(mailbox.receiver.recv().await.is_some());
        assert!(mailbox.receiver.recv().await.is_none());

        Ok(())
    }
}
