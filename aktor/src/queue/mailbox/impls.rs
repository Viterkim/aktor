use super::*;
use crate::{
    AktorFailureInput, AktorPhase,
    group::turns::Asks,
    owner_tasks::JobOwner,
    panic::{catch, dispose_secondary},
};
#[cfg(test)]
use core::future::poll_fn;
use core::task::{Context, Poll, ready};
use er::*;

impl Ready {
    pub fn wake(self, admission: &Admission) {
        if !self.cancelled
            && let Some(wake) = self.owner
        {
            wake.wake_by_ref(|payload| admission.caught(payload));
        }
    }
}

impl<M> Queue<M> {
    // Only one side gets `prepared`. A sender that gets it doesn't wake the owner, because the owner still has to
    // look at the queue. When the owner gets it first, the sender has to wake it.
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

        waiting.wake(&self.admission);
    }

    fn nudge(&self) {
        let (waiting, watching) = {
            let mut entries = lock(&self.entries);

            entries.nudged = true;
            (self.take_waiting(&mut entries), entries.watching.take())
        };

        waiting.wake(&self.admission);
        watching.wake(|payload| self.admission.caught(payload));
    }

    fn close(&self) {
        let waiting = {
            let mut entries = lock(&self.entries);
            self.admission
                .receiver_closed
                .store(true, Ordering::Release);

            self.take_waiting(&mut entries)
        };

        waiting.wake(&self.admission);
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
        let (messages, waiting, watching) = {
            let mut entries = lock(&self.entries);
            entries.receiving = false;
            (
                core::mem::take(&mut entries.messages),
                core::mem::take(&mut entries.waiting_calls),
                entries.watching.take(),
            )
        };
        drop(watching);

        let mut places = 0;
        let queued = messages.into_iter().map(|(message, slot)| {
            if let Slot::Call(_) = slot {
                places += 1;
            }
            message
        });
        let queued = queued
            .chain(waiting.into_iter().map(|(_, message)| message))
            .collect();

        if places > 0 {
            lock(&self.entries).places += places;
        }
        queued
    }

    #[cold]
    fn close_if_stuck(&self, owner: &JobOwner, done: u32) -> Option<Stuck> {
        let grace = owner.kill.grace();
        let looked = Looked::now(done);
        let mut entries = lock(&self.entries);
        if !entries.receiving {
            return None;
        }
        let waiting = entries.piled_up(self.capacity)?;
        // A call finished while this push slept, so `looked.now` is too old to count from.
        if entries.watch.done(&self.completed) != looked.done {
            return None;
        }

        // Ask under the lock like `stop_asking`, otherwise one can undo the other.
        let poke = owner.turns.ask(Asks::PushesPileUp, looked.now);
        let lost = owner.turns.lost(looked.now);
        let stuck = entries.watch.pushed_at(waiting, grace, looked.now, lost);
        entries.receiving = stuck.is_none();
        drop(entries);

        if let Some(poke) = poke {
            poke.wake();
        }
        stuck
    }
}

impl<M> Entries<M> {
    fn piled_up(&self, capacity: usize) -> Option<usize> {
        let waiting = self.messages.len() - self.services;

        piled_up(waiting, capacity).then_some(waiting)
    }

    fn enter(&mut self, message: M) -> u64 {
        self.last_call += 1;
        let call = self.last_call;

        if self.places == 0 {
            self.waiting_calls.push_back((call, message));
        } else {
            self.places -= 1;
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
        self.release();
        Some(message)
    }

    fn release(&mut self) {
        match self.waiting_calls.pop_front() {
            Some((call, message)) => self.messages.push_back((message, Slot::Call(call))),
            None => self.places += 1,
        }
    }
}

impl<M: Mail> Entries<M> {
    fn pushes_never_ran(&mut self) -> Option<PushesNeverRan> {
        if core::mem::replace(&mut self.told, true) {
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
        let queue = &self.sender.sender.0;
        let withdrawn = lock(&queue.entries).withdraw(self.call);
        if let Some(message) = withdrawn {
            give_up(message, &queue.admission);
        }
    }
}
impl<M: Mail> Drop for Queued<M> {
    fn drop(&mut self) {
        if !self.answered {
            M::leaves(self);
        }
    }
}

/// Dropping the message runs user code, and a second panic while we're unwinding would abort.
fn give_up<M: Mail>(message: M, admission: &Admission) {
    if !std::thread::panicking() {
        return message.discard();
    }

    let place = message.operation().caller;
    if let Err(payload) = catch(|| message.discard()) {
        match admission.owner.get() {
            Some(owner) => {
                owner.unwinding(payload, Some(place));
            }
            None => dispose_secondary(payload),
        }
    }
}

type Refused<M> = (Arc<HandleInner<M>>, M);

impl<M> Sender<M> {
    pub fn send(sender: Arc<HandleInner<M>>, message: M) -> Result<Queued<M>, Refused<M>>
    where
        M: Mail,
    {
        let queue = &sender.sender.0;
        let mut entries = lock(&queue.entries);
        if !entries.receiving || queue.admission.is_closed() {
            drop(entries);
            return Err((sender, message));
        }

        let call = entries.enter(message);
        let ready = queue.take_waiting(&mut entries);
        drop(entries);
        ready.wake(&queue.admission);
        Ok(Queued {
            sender,
            call,
            answered: false,
        })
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
        let piled_up = entries.piled_up(self.0.capacity).is_some();
        let done = piled_up.then(|| entries.watch.done(&self.0.completed));
        let ready = self.0.take_waiting(&mut entries);
        drop(entries);

        let stuck = done
            .zip(admission.owner.get())
            .and_then(|(done, owner)| self.0.close_if_stuck(owner, done));
        Ok((ready, stuck))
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
    pub fn withdraw_service(&self, ours: impl Fn(&M) -> bool) -> Option<M> {
        let mut entries = lock(&self.0.entries);

        let index = entries
            .messages
            .iter()
            .position(|(message, slot)| match slot {
                Slot::Service => ours(message),
                Slot::Call(_) | Slot::Pushed => false,
            })?;
        let (message, _) = entries.messages.remove(index)?;

        entries.services -= 1;
        Some(message)
    }

    #[cfg(aktor_threads)]
    pub fn capacity(&self) -> usize {
        lock(&self.0.entries).places
    }

    pub fn nudge(&self) {
        self.0.nudge();
    }

    pub fn left_behind(&self, owner: &JobOwner)
    where
        M: Mail,
    {
        let running = {
            let entries = lock(&self.0.entries);
            let done = self.0.completed.load(Ordering::Acquire);
            entries.watch.running.filter(|_| !done)
        };

        if let Some(running) = running {
            let source = owner.source(running.phase());
            let failure = er_new!(source, "it blocks its thread and nobody can cut that");
            owner.kill.fail(AktorFailureInput::from_tree(failure));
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

    #[cfg(test)]
    pub async fn recv(&mut self) -> Option<M> {
        #[cfg(aktor_tokio)]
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

    pub fn poll_mail(&mut self, cx: &mut Context<'_>) -> Poll<Received<M>>
    where
        M: crate::serve::Mail,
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
            self.wake = Some(Arc::new(Theirs::of(cx)));
        } else if prepared
            && self.queue.completed.load(Ordering::Acquire)
            && !self.queue.admission.is_closed()
            && !self.queue.senders_closed.load(Ordering::Acquire)
        {
            return Poll::Pending;
        }

        let mut entries = lock(&self.queue.entries);

        // Check nudges before the queue, so a pending force stops the next call from starting.
        if entries.nudged {
            entries.nudged = false;
            return Poll::Ready(Received::Nudged);
        }

        match self.pop(&mut entries) {
            Ok(message) => {
                if entries.messages.is_empty() && entries.waiting.is_none() {
                    entries.waiting = self.wake.clone();
                    self.queue.prepared.store(true, Ordering::Relaxed);
                }

                entries.watch.refresh(&self.queue.completed);
                entries.watch.running = operation(&message);
                if !entries.watch.is_counting()
                    && let Some(owner) = self.queue.admission.owner.get()
                    && owner.turns.asks(Asks::PushesPileUp)
                {
                    owner.turns.stop_asking(Asks::PushesPileUp);
                }
                drop(entries);
                Poll::Ready(Received::Message(message))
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
        let wake = Theirs::of(cx);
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

    fn pop(&self, entries: &mut Entries<M>) -> Result<M, mpsc::error::TryRecvError> {
        if !entries.receiving {
            Err(mpsc::error::TryRecvError::Disconnected)
        } else if let Some((message, slot)) = entries.messages.pop_front() {
            match slot {
                Slot::Call(_) => entries.release(),
                Slot::Service => entries.services -= 1,
                Slot::Pushed => {}
            }
            Ok(message)
        } else if self.queue.admission.is_closed()
            || self.queue.senders_closed.load(Ordering::Acquire)
        {
            // This is the owner's last look at the queue. A message that lands after it would never run.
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
        self.queue.close();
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
            places: capacity,
            last_call: 0,
            waiting_calls: VecDeque::new(),
            messages: VecDeque::with_capacity(1),
            services: 0,
            watch: Default::default(),
            waiting: None,
            nudged: false,
            watching: Theirs::default(),
            told: false,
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
                    panic!("it has a place");
                };
                queued.answered();
            }));
        });

        assert!(mailbox.receiver.recv().await.is_some());
        assert!(mailbox.receiver.recv().await.is_none());

        Ok(())
    }
}
