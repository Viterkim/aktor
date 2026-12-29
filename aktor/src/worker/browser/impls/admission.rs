use super::super::*;
use crate::group::Instant;

impl Queue {
    fn enter(&mut self, id: u64, kind: CallKind, capacity: usize) {
        match kind {
            CallKind::Awaited if self.awaited == capacity => {
                self.waiting.push_back(id);
                return;
            }
            CallKind::Awaited => self.awaited += 1,
            CallKind::Pushed => {}
            CallKind::Latest => self.latest += 1,
        }

        self.calls.push_back((id, kind));
    }

    pub fn start_next(&mut self) -> Option<u64> {
        let (id, kind) = self.calls.pop_front()?;
        trim_queue(&mut self.calls);

        match kind {
            CallKind::Awaited => self.release_slot(),
            CallKind::Pushed => {}
            CallKind::Latest => self.latest -= 1,
        }

        Some(id)
    }

    fn release_slot(&mut self) {
        if let Some(next) = self.waiting.pop_front() {
            self.calls.push_back((next, CallKind::Awaited));
            trim_queue(&mut self.waiting);
        } else {
            self.awaited -= 1;
        }
    }

    fn cancel_awaited(&mut self, id: u64) -> bool {
        if let Ok(at) = self.waiting.binary_search(&id) {
            self.waiting.remove(at);
            return true;
        }

        let Some(at) = self.calls.iter().position(|(call, _)| *call == id) else {
            return false;
        };

        self.calls.remove(at);
        self.release_slot();
        true
    }
}

impl Outstanding {
    fn find(&self, id: u64) -> Result<usize, usize> {
        self.0.binary_search_by_key(&id, |(id, _)| *id)
    }

    pub fn insert(&mut self, id: u64, work: Work) {
        let (Ok(at) | Err(at)) = self.find(id);
        self.0.insert(at, (id, work));
    }

    pub fn get(&self, id: u64) -> Option<&Work> {
        let at = self.find(id).ok()?;
        self.0.get(at).map(|(_, work)| work)
    }

    pub fn get_mut(&mut self, id: u64) -> Option<&mut Work> {
        let at = self.find(id).ok()?;
        self.0.get_mut(at).map(|(_, work)| work)
    }

    pub fn remove(&mut self, id: u64) -> Option<Work> {
        let at = self.find(id).ok()?;
        let removed = self.0.remove(at);
        trim_queue(&mut self.0);
        removed.map(|(_, work)| work)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Inner {
    pub fn next_id(&self) -> u64 {
        let id = self.next.get();
        self.next.set(id + 1);
        id
    }

    pub fn enqueue(self: &Rc<Self>, id: u64, operation: AktorOperation, job: Job) {
        let kind = match &job {
            Job::Call { kind, .. } => *kind,
            Job::Latest(_) => CallKind::Latest,
        };

        self.outstanding
            .borrow_mut()
            .insert(id, Work { operation, job });

        let mut queue = self.queue.borrow_mut();
        queue.enter(id, kind, self.capacity);

        let pushed = match kind {
            CallKind::Pushed => true,
            CallKind::Awaited | CallKind::Latest => false,
        };
        if pushed
            && matches!(*self.ready.borrow(), Some(Ok(())))
            && let waiting = queue.calls.len() - queue.latest
            && crate::report::piled_up(waiting, self.capacity)
            && let Some(grace) = self.group.grace()
            && let Some(stuck) = queue.watch.pushed(waiting, grace, &Instant::now())
        {
            drop(queue);
            let failure = WireFailure::from_tree(er_new!(WorkerCause::Full, stuck));
            self.fail(failure);
            return;
        }

        drop(queue);
        self.pump();
    }

    pub fn abandon_reply(self: &Rc<Self>, id: u64) {
        let mut outstanding = self.outstanding.borrow_mut();
        let Some(work) = outstanding.get_mut(id) else {
            return;
        };
        let Job::Call { answer, kind, .. } = &mut work.job else {
            return;
        };

        let answer = answer.take();
        let awaited = match kind {
            CallKind::Awaited => true,
            CallKind::Pushed | CallKind::Latest => false,
        };

        let never_sent = if awaited && self.queue.borrow_mut().cancel_awaited(id) {
            outstanding.remove(id)
        } else {
            None
        };

        drop(outstanding);
        drop((answer, never_sent));

        if awaited
            && self.active.get() == Some(id)
            && !self.executing.get()
            && let Err(error) = self.post(&Incoming::GaveUp { id })
        {
            self.fail(WireFailure::from_tree(error));
        }
    }

    pub fn withdrawn(self: &Rc<Self>, id: u64) {
        if self.failed.get() {
            return;
        }
        if self.active.get() != Some(id) {
            self.fail_cause(self.wrong_call("Withdrawn", id));
            return;
        }

        self.active.set(None);
        let work = self.outstanding.borrow_mut().remove(id);
        self.queue.borrow_mut().watch.finished();
        drop(work);
        self.pump();
    }

    pub fn take_input(self: &Rc<Self>, id: u64) -> Option<Incoming> {
        let mut outstanding = self.outstanding.borrow_mut();
        let Some(work) = outstanding.get_mut(id) else {
            drop(outstanding);
            self.fail_cause(WorkerCause::lost_call(id));
            return None;
        };
        self.queue.borrow_mut().watch.running = Some(work.operation);
        let operation = work.operation;
        let call = |input| Incoming::Call {
            id,
            operation: operation.name.into(),
            input,
        };

        let service = match &mut work.job {
            Job::Call { input, .. } => {
                if let Some(input) = input.take() {
                    return Some(call(input));
                }
                None
            }
            Job::Latest(service) => service.take(),
        };
        drop(outstanding);

        let Some(service) = service else {
            self.fail_cause(WorkerCause::no_input(operation.name));
            return None;
        };

        // The encoder can call this worker. Don't pump recursively.
        self.pump_held.set(true);
        let encoded = service.take();
        self.pump_held.set(false);

        let mut outstanding = self.outstanding.borrow_mut();
        let (work, error) = match encoded {
            Ok(input) => {
                let Some(work) = outstanding.get_mut(id) else {
                    drop(outstanding);
                    let error = match self.finished.get() {
                        Some(Err(error)) => error.clone(),
                        Some(Ok(())) | None => WireFailure::new(WorkerCause::Closed),
                    };
                    service.answer(Err(error), &core::convert::identity);
                    return None;
                };
                work.job = Job::Latest(Some(service));

                return Some(call(input));
            }
            Err(error) => (outstanding.remove(id), error),
        };
        drop(outstanding);

        if work.is_some() {
            self.queue.borrow_mut().watch.finished();
        }

        let record = |error| self.record_call_error(operation, error);
        if let Some(error) = service.answer(Err(WireFailure::from_tree(error)), &record) {
            self.remember_failure(error);
        }

        self.pump();
        None
    }
}
