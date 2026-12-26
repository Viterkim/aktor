use super::super::*;
use crate::{
    group::Instant,
    report::{Judged, TICKS},
};

impl Queue {
    fn enter(&mut self, id: u64, place: Place, capacity: usize) {
        match place {
            Place::Awaited if self.places_taken == capacity => {
                self.waiting_for_a_place.push_back(id);
                return;
            }
            Place::Awaited => self.places_taken += 1,
            Place::Pushed => {}
            Place::Latest => self.latest += 1,
        }

        self.line.push_back((id, place));
    }

    pub fn start_next(&mut self) -> Option<u64> {
        let (id, place) = self.line.pop_front()?;

        match place {
            Place::Awaited => self.gives_place_back(),
            Place::Pushed => {}
            Place::Latest => self.latest -= 1,
        }

        Some(id)
    }

    fn gives_place_back(&mut self) {
        if let Some(next) = self.waiting_for_a_place.pop_front() {
            self.line.push_back((next, Place::Awaited));
        } else {
            self.places_taken -= 1;
        }
    }

    fn give_up(&mut self, id: u64) -> bool {
        if let Ok(at) = self.waiting_for_a_place.binary_search(&id) {
            self.waiting_for_a_place.remove(at);
            return true;
        }

        let Some(at) = self.line.iter().position(|(call, _)| *call == id) else {
            return false;
        };

        self.line.remove(at);
        self.gives_place_back();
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
        self.0.remove(at).map(|(_, work)| work)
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
        let place = match &job {
            Job::Call { place, .. } => *place,
            Job::Latest(_) => Place::Latest,
        };
        self.outstanding
            .borrow_mut()
            .insert(id, Work { operation, job });

        let mut queue = self.queue.borrow_mut();
        queue.enter(id, place, self.capacity);

        let pushed = match place {
            Place::Pushed => true,
            Place::Awaited | Place::Latest => false,
        };
        if pushed
            && matches!(*self.ready.borrow(), Some(Ok(())))
            && let waiting = queue.line.len() - queue.latest
            && crate::report::piled_up(waiting, self.capacity)
        {
            let grace = self.group.grace();
            match queue.watch.pushed(waiting, grace, &Instant::now(), false) {
                Judged::Fine => {}
                Judged::Ask => {
                    self.ticks(queue.watch.call(), grace / TICKS);
                }
                Judged::Stuck(stuck) => {
                    drop(queue);
                    let failure = WireFailure::from_tree(er_new!(WorkerCause::Full, stuck));
                    self.fail_error(failure);
                    return;
                }
            }
        }

        drop(queue);
        self.pump();
    }

    /// The timer runs on our own thread, because when that's busy the worker's answer still waits there.
    fn ticks(self: &Rc<Self>, call: u32, every: core::time::Duration) {
        let inner = Rc::downgrade(self);

        wasm_bindgen_futures::spawn_local(async move {
            loop {
                crate::timeout::browser_sleep(every).await;

                let Some(inner) = inner.upgrade() else {
                    return;
                };
                let watch = &mut inner.queue.borrow_mut().watch;
                if watch.call() != call || !watch.ticked() {
                    return;
                }
            }
        });
    }

    pub fn abandon_reply(self: &Rc<Self>, id: u64) {
        let mut outstanding = self.outstanding.borrow_mut();
        let Some(work) = outstanding.get_mut(id) else {
            return;
        };
        let Job::Call { answer, place, .. } = &mut work.job else {
            return;
        };

        let answer = answer.take();
        let awaited = match place {
            Place::Awaited => true,
            Place::Pushed | Place::Latest => false,
        };

        let never_sent = if awaited && self.queue.borrow_mut().give_up(id) {
            outstanding.remove(id)
        } else {
            None
        };

        drop(outstanding);
        drop((answer, never_sent));

        // The worker has the call and didn't say that it started, so only the worker knows.
        if awaited
            && self.active.get() == Some(id)
            && !self.executing.get()
            && let Err(error) = self.post(&Incoming::GaveUp { id })
        {
            self.fail_error(WireFailure::from_tree(error));
        }
    }

    pub fn withdrawn(self: &Rc<Self>, id: u64) {
        if self.failed.get() {
            return;
        }
        if self.active.get() != Some(id) {
            self.fail(self.wrong_call("Withdrawn", id));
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
            self.fail(WorkerCause::lost_call(id));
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
            self.fail(WorkerCause::no_input(operation.name));
            return None;
        };

        // The user's encoder can call this worker again, and that must not pump.
        self.pump_held.set(true);
        let encoded = service.take();
        self.pump_held.set(false);

        let mut outstanding = self.outstanding.borrow_mut();
        let (work, error) = match encoded {
            Ok(input) => {
                let Some(work) = outstanding.get_mut(id) else {
                    drop(outstanding);
                    let error = match &*self.finished.borrow() {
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
        let record = |mut error: WireFailure| {
            error.failure_id = Some(self.record_at(operation.phase(), &error));
            error
        };
        if let Some(error) = service.answer(Err(WireFailure::from_tree(error)), &record) {
            self.remember_failure(error);
        }

        self.pump();
        None
    }
}
