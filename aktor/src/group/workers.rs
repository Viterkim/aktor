use super::*;
use crate::{
    ActorId, AktorFailureSource,
    executor::aktor_block_on,
    panic::catch,
    setup::work::NativeTask,
    slot::native::Parker,
    work::{Pool as Queue, Unavailable},
};
use core::{
    future::poll_fn,
    sync::atomic::AtomicUsize,
    task::{Poll, Waker},
};
use er::*;
use std::{
    collections::VecDeque,
    io,
    thread::{self, JoinHandle},
};

#[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_vendor = "apple"
))]
fn thread_cpu() -> Option<Duration> {
    use rustix::time::{ClockId, clock_gettime};

    let time = clock_gettime(ClockId::ThreadCPUTime);
    Some(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}
#[cfg(windows)]
use aktor_alarm::thread_cpu;
#[cfg(not(any(
    windows,
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    target_vendor = "apple"
)))]
fn thread_cpu() -> Option<Duration> {
    None
}

const MAX_PER_QUEUE: usize = 16;

#[derive(Default)]
pub struct Workers {
    queues: [Tasks; Queue::MANAGED.len()],
    threads: BTreeMap<ActorId, Worker>,
    limit: usize,
    pub(super) closed: bool,
}

#[derive(Default)]
struct Tasks {
    pending: BTreeMap<ActorId, NativeTask>,
    ready: VecDeque<NativeTask>,
    resume_first: bool,
    rejected: VecDeque<(NativeTask, io::Error)>,
    rejecting: usize,
}

impl Tasks {
    fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.ready.is_empty()
    }

    fn resumes(&self) -> bool {
        !self.ready.is_empty() && (self.pending.is_empty() || self.resume_first)
    }

    fn next(&mut self) -> Option<NativeTask> {
        if self.resumes() {
            self.resume_first = false;
            let job = self.ready.pop_front();
            crate::room::trim_queue(&mut self.ready);
            job
        } else {
            self.resume_first = true;
            self.pending.pop_first().map(|(_, task)| task)
        }
    }

    fn expired(&mut self, stalled: &Unavailable) -> Vec<NativeTask> {
        let mut expired: Vec<_> = self
            .pending
            .extract_if(.., |_, task| stalled.expired(task.queued_at))
            .map(|(_, task)| task)
            .collect();
        let count = self
            .ready
            .iter()
            .take_while(|task| stalled.expired(task.queued_at))
            .count();
        expired.extend(self.ready.drain(..count));
        expired
    }

    fn drain(&mut self) -> impl Iterator<Item = NativeTask> + use<> {
        core::mem::take(&mut self.pending)
            .into_values()
            .chain(core::mem::take(&mut self.ready))
    }
}

struct Worker {
    queue: Queue,
    name: String,
    join: Option<JoinHandle<()>>,
    idle: Option<Waker>,
    abandoned: Option<Instant>,
    retiring: bool,
    id: thread::ThreadId,
    current: Arc<AtomicUsize>,
}

enum Dispatch {
    Normal,
    AfterWait,
    Stalled(ActorId),
}

impl Worker {
    fn accepts_jobs(&self) -> bool {
        !self.retiring && self.abandoned.is_none()
    }
}
impl Workers {
    pub(super) fn waiting_task(&self, queue: Queue) -> Option<Arc<crate::work::Work>> {
        let jobs = &self.queues[queue as usize];
        let task = if jobs.resumes() {
            jobs.ready.front()?
        } else {
            jobs.pending.first_key_value()?.1
        };
        Some(task.work().clone())
    }

    fn accepting(&self, queue: Queue) -> impl Iterator<Item = &Worker> {
        self.threads
            .values()
            .filter(move |worker| worker.queue == queue && worker.accepts_jobs())
    }

    fn room(&self, queue: Queue) -> usize {
        let used = self
            .threads
            .values()
            .filter(|worker| worker.queue == queue)
            .count();
        MAX_PER_QUEUE.saturating_sub(used)
    }

    fn can_resume_here(&self, queue: Queue) -> bool {
        let here = crate::work::current_thread_id();
        let ready = self.queues[queue as usize].ready.len();

        // A task can wake its neighbour and then yield itself. Both are still up for grabs.
        self.accepting(queue).any(|worker| {
            worker.id == here
                && (ready <= 2 || worker.current.load(Ordering::Acquire) == usize::MAX)
        })
    }

    fn take_idle(&mut self, queue: Queue, borrow_idle: bool) -> Option<Waker> {
        let queues = &self.queues;
        let worker = self
            .threads
            .values_mut()
            .filter(|worker| worker.idle.is_some() && worker.accepts_jobs())
            .find(|worker| {
                worker.queue == queue || (borrow_idle && queues[worker.queue as usize].is_empty())
            })?;

        worker.queue = queue;
        worker.idle.take()
    }

    pub fn contains(&self, id: thread::ThreadId) -> bool {
        self.threads.values().any(|worker| worker.id == id)
    }

    pub fn joining(&self) -> impl Iterator<Item = &String> {
        self.threads
            .values()
            .filter(|worker| worker.join.is_none())
            .map(|worker| &worker.name)
    }

    pub fn hanging(&self) -> impl Iterator<Item = &String> {
        self.threads
            .values()
            .filter(|worker| (worker.join.is_none() || self.closed) && worker.abandoned.is_none())
            .map(|worker| &worker.name)
    }
}

impl AktorKillSwitch {
    pub(crate) fn enqueue_task(&self, mut task: NativeTask) {
        let work = task.work();
        let id = work.id;
        let mut state = self.control.lock();
        if state.workers.closed || (!work.has_run() && work.is_cut()) {
            drop(state);
            if work.has_run() {
                self.reject_tasks(work.pool(), [(task, io::ErrorKind::Interrupted.into())]);
            } else {
                task.reject(io::ErrorKind::Interrupted.into());
            }
            return;
        }

        let queue = work.pool();
        let started = work.has_run();
        let stopping = started && work.stop.is_stopping();
        if state.workers.threads.len() >= MAX_PER_QUEUE
            && state.workers.accepting(queue).next().is_none()
        {
            task.queued_at = Some(Instant::now());
        }

        let jobs = &mut state.workers.queues[queue as usize];
        if started {
            jobs.ready.push_back(task);
            if stopping {
                drop(state);
                self.wake_on_stop(queue);
                return;
            }
            if jobs.pending.is_empty() && state.workers.can_resume_here(queue) {
                let watch = !state.watching_tasks;
                drop(state);
                if watch {
                    self.watch_tasks();
                }
                return;
            }
        } else {
            jobs.pending.insert(id, task);
        }
        drop(state);
        self.dispatch_task(queue);
    }

    pub(crate) fn wake_on_stop(&self, queue: Queue) {
        let mut state = self.control.lock();
        let workers = &mut state.workers;
        let jobs = &workers.queues[queue as usize];
        // Closing refuses new submissions. A last poll already queued can still need a worker.
        if jobs.ready.is_empty() {
            return;
        }

        // The worker that kept the handoff can block, and so can the job ahead of this one.
        let mut left = jobs.pending.len() + jobs.ready.len();
        let mut wakes = Vec::new();
        while left > 0 {
            let Some(wake) = workers.take_idle(queue, workers.room(queue) > 0) else {
                break;
            };
            wakes.push(wake);
            left -= 1;
        }
        let free = workers
            .limit
            .saturating_sub(workers.accepting(queue).count());
        drop(state);

        for wake in wakes {
            wake.wake();
        }
        for _ in 0..left.min(free) {
            self.dispatch_task(queue);
        }
        if left > 0 {
            self.watch_tasks();
        }
    }

    pub(crate) fn cancel_task(&self, id: ActorId) {
        let mut state = self.control.lock();
        for queue in Queue::MANAGED {
            if let Some(task) = state.workers.queues[queue as usize].pending.remove(&id) {
                drop(state);
                self.reject_tasks(queue, [(task, io::ErrorKind::Interrupted.into())]);
                return;
            }
        }
    }

    fn reject_tasks(&self, queue: Queue, tasks: impl IntoIterator<Item = (NativeTask, io::Error)>) {
        let mut state = self.control.lock();
        let jobs = &mut state.workers.queues[queue as usize];
        let room = MAX_PER_QUEUE - jobs.rejecting;
        jobs.rejected.extend(tasks);
        let start = jobs.rejected.len().min(room);
        jobs.rejecting += start;
        drop(state);

        // A cancelled closure can block in drop waiting for another task's end.
        for _ in 0..start {
            let app = self.clone();
            if let Err(error) = start_reaper(move || app.reject_queued(queue)) {
                self.fail(AktorFailureInput::from_tree(er_new!(
                    AktorFailureSource::GroupDriver,
                    error
                )));
            }
        }
    }

    fn reject_queued(&self, queue: Queue) {
        loop {
            let mut state = self.control.lock();
            let jobs = &mut state.workers.queues[queue as usize];
            let Some((task, error)) = jobs.rejected.pop_front() else {
                jobs.rejecting -= 1;
                return;
            };
            drop(state);

            task.reject(error);
        }
    }

    fn dispatch_task(&self, queue: Queue) {
        self.dispatch(queue, Dispatch::Normal);
    }

    pub(super) fn help_queue(&self, work: &crate::work::Work) {
        self.dispatch(work.pool(), Dispatch::Stalled(work.id));
    }

    fn after_wait(&self, queue: Queue) {
        let count = {
            let state = self.control.lock();
            let workers = &state.workers;
            let jobs = &workers.queues[queue as usize];
            (jobs.pending.len() + jobs.ready.len()).min(workers.room(queue))
        };
        for _ in 0..count {
            self.dispatch(queue, Dispatch::AfterWait);
        }
    }

    fn dispatch(&self, queue: Queue, reason: Dispatch) {
        let mut state = self.control.lock();
        let workers = &mut state.workers;
        if workers.queues[queue as usize].is_empty() {
            return;
        }

        if workers.limit == 0 {
            workers.limit = thread::available_parallelism().map_or(2, |n| n.get().clamp(2, 8));
        }
        let available = workers.accepting(queue).count();
        let full = workers.room(queue) == 0;
        let expand = !matches!(reason, Dispatch::Normal) || available < workers.limit;
        let borrow_idle = !full && expand;
        let wake = workers.take_idle(queue, borrow_idle);
        if wake.is_some() || !expand {
            drop(state);

            match wake {
                Some(wake) => wake.wake(),
                None => self.watch_tasks(),
            }
            return;
        }

        if full {
            let stalled = matches!(reason, Dispatch::Stalled(id)
                if workers.waiting_task(queue).is_some_and(|work| work.id == id));
            if (workers.closed || stalled)
                && let Some(unavailable) = Unavailable::all(
                    workers
                        .threads
                        .values()
                        .filter(|worker| worker.queue == queue)
                        .map(|worker| worker.abandoned.filter(|_| !worker.retiring)),
                )
            {
                let jobs = &mut workers.queues[queue as usize];
                let tasks = if workers.closed {
                    jobs.drain().collect()
                } else {
                    jobs.expired(&unavailable)
                };
                drop(state);
                if !tasks.is_empty() {
                    self.reject_tasks(
                        queue,
                        tasks
                            .into_iter()
                            .map(|task| (task, io::Error::other("no healthy task worker left"))),
                    );
                }
            } else {
                drop(state);
                self.watch_tasks();
            }
            return;
        }

        let id = ActorId::next();
        let name = format!("aktor task {}", id.0);
        let app = self.clone();
        let current = Arc::new(AtomicUsize::new(usize::MAX));
        let polling = current.clone();

        // The worker takes this same lock before it can take a job or hand its join to the reaper.
        let started = thread::Builder::new().name(name.clone()).spawn(move || {
            let result = catch(|| app.run_worker(id, queue, &polling));
            app.retire_worker(id);
            if let Err(payload) = result {
                app.driver_panicked(payload);
            }
        });
        match started {
            Ok(join) => {
                workers.threads.insert(
                    id,
                    Worker {
                        queue,
                        name,
                        current,
                        id: join.thread().id(),
                        join: Some(join),
                        idle: None,
                        abandoned: None,
                        retiring: false,
                    },
                );
            }
            Err(_) if available > 0 => {
                let wake = workers.take_idle(queue, true);
                drop(state);
                if let Some(wake) = wake {
                    wake.wake();
                }
                self.watch_tasks();
            }
            Err(error) => {
                let pending = workers.queues[queue as usize].drain();
                drop(state);
                let error = error.to_string();
                self.reject_tasks(
                    queue,
                    pending.map(|task| (task, io::Error::other(error.clone()))),
                );
            }
        }
    }

    fn run_worker(&self, id: ActorId, queue: Queue, current: &AtomicUsize) {
        if let Err(error) = Parker::prepare() {
            let rejected = self.control.lock().workers.queues[queue as usize].next();
            if let Some(task) = rejected {
                task.reject(error);
            }
            return;
        }

        self.task_runtime()
            .with_task_runtime(|| aktor_block_on(self.drive_worker(id, current)));
    }

    async fn drive_worker(&self, id: ActorId, current: &AtomicUsize) {
        let mut polls = 0;
        while let Some((queue, task)) = self.take_task(id).await {
            let start = if !task.work().has_run()
                || matches!(queue, Queue::PlainWait | Queue::PlainLeave)
            {
                thread_cpu().map(|cpu| (Instant::now(), cpu))
            } else {
                None
            };
            if !task
                .run(|| current.store(usize::MAX, Ordering::Release))
                .await
            {
                return;
            }

            // Several disk reads can wait together. More sorts just compete for the same cores.
            if let Some((wall, cpu)) = start
                && wall.elapsed() >= Duration::from_millis(4)
                && let Some(spent) = thread_cpu().and_then(|now| now.checked_sub(cpu))
                && spent <= Duration::from_millis(1)
            {
                self.after_wait(queue);
            }

            // Tasks can wake each other forever without giving the app's other threads a turn.
            polls += 1;
            if polls == 64 {
                thread::yield_now();
                polls = 0;
            }
        }
    }

    async fn take_task(&self, id: ActorId) -> Option<(Queue, NativeTask)> {
        poll_fn(|cx| {
            let mut state = self.control.lock();
            let workers = &mut state.workers;
            let Some(worker) = workers.threads.get_mut(&id) else {
                return Poll::Ready(None);
            };
            worker.current.store(usize::MAX, Ordering::Release);
            worker.idle = None;
            if !workers.closed {
                worker.abandoned = None;
            }

            let queue = worker.queue;
            if let Some(task) = workers.queues[queue as usize].next() {
                let work = task.work();
                worker.current.store(work.id.0, Ordering::Release);

                // A stop can queue the last poll after the runner has left this task behind.
                if worker.abandoned.is_none() && work.leaves_body() && work.stop.is_stopping() {
                    worker.abandoned.get_or_insert_with(Instant::now);
                    let closed = workers.closed;
                    drop(state);

                    self.dispatch_task(queue);
                    if closed {
                        self.wake_waiting();
                    }
                }
                return Poll::Ready(Some((queue, task)));
            }

            let spare = workers
                .threads
                .values()
                .filter(|worker| worker.idle.is_some() && worker.accepts_jobs())
                .count();
            let Some(worker) = workers.threads.get_mut(&id) else {
                return Poll::Ready(None);
            };
            if workers.closed || spare >= workers.limit {
                worker.retiring = true;
                return Poll::Ready(None);
            }

            worker.idle = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    pub fn abandon_worker(&self, id: ActorId) {
        let mut state = self.control.lock();
        let worker = state
            .workers
            .threads
            .values_mut()
            .find(|worker| worker.current.load(Ordering::Acquire) == id.0);
        let Some(worker) = worker else {
            return;
        };
        worker.abandoned.get_or_insert_with(Instant::now);
        let queue = worker.queue;
        drop(state);

        self.dispatch_task(queue);
        self.wake_waiting();
    }

    fn retire_worker(&self, id: ActorId) {
        let join = {
            let mut state = self.control.lock();
            let Some(worker) = state.workers.threads.get_mut(&id) else {
                return;
            };
            worker.retiring = true;
            worker.idle = None;
            worker.join.take()
        };

        let Some(join) = join else {
            return;
        };
        self.control.check_stops();
        let app = self.clone();
        let reap = move || {
            if let Err(payload) = join.join() {
                app.driver_panicked(payload);
            }
            let worker = app.control.lock().workers.threads.remove(&id);
            app.wake_waiting();
            app.unregister_finished_runner();
            if let Some(worker) = worker {
                app.dispatch_task(worker.queue);
            }
        };
        if let Err(error) = start_reaper(reap) {
            self.fail(AktorFailureInput::from_tree(er_new!(
                AktorFailureSource::GroupDriver,
                error
            )));
        }
    }

    pub(crate) fn close_workers(&self) {
        let mut state = self.control.lock();
        state.workers.closed = true;
        let wakes: Vec<_> = state
            .workers
            .threads
            .values_mut()
            .filter_map(|worker| worker.idle.take())
            .collect();
        drop(state);

        for wake in wakes {
            wake.wake();
        }
    }

    pub(crate) async fn wait_for_workers(&self) {
        let mut changed = self.control.changes();
        while self
            .control
            .lock()
            .workers
            .threads
            .values()
            .any(|worker| worker.abandoned.is_none())
        {
            if changed.changed().await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests;
