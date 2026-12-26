use super::*;
use crate::{
    panic::{caught, lines},
    report::{Verdict, tell_open},
    threads::impls::{lose_at_stop, lose_later, next_id, open},
    timeout::browser_sleep,
};
use core::{cell::Cell, pin::pin, time::Duration};
use futures_util::future::{Either, select};
use wasm_bindgen_futures::spawn_local;

const IDLE: Duration = Duration::from_secs(30);

pub fn join(job: &Arc<Job>, workers: usize) {
    let Some(app) = job.app.as_ref().and_then(WeakKill::upgrade) else {
        return;
    };

    // A host that just left doesn't take the job, and isn't on the list the next time.
    while let Some(host) = app.find_host(workers, || None) {
        if !host.is_up() || host.give(job) {
            return;
        }
    }
}

/// Only on the page.
pub fn share(job: Arc<Job>, workers: usize) {
    let stopped = job.work.as_ref().is_some_and(|work| work.is_cut());
    let app = job.app.as_ref().filter(|_| !stopped);
    let Some((weak, app)) = app.and_then(|app| Some((app.clone(), app.upgrade()?))) else {
        lose_later(job, Lost::Unstarted);
        return;
    };

    loop {
        let mut new = None;
        let host = app.find_host(workers, || {
            let host = Arc::new(Host {
                app: weak.clone(),
                sleeper: Sleeper::default(),
                desk: lock::new(HostDesk::default()),
            });
            new = Some(host.clone());
            Some(host)
        });

        let took = host.is_some_and(|host| host.give(&job));
        if let Some(host) = new {
            open(host.job());
        }
        if took {
            lose_at_stop(job);
            return;
        }
    }
}

impl Host {
    pub fn takes(&self) -> bool {
        let desk = lock::lock(&self.desk);
        !desk.retires && !desk.gone
    }

    pub fn is_gone(&self) -> bool {
        lock::lock(&self.desk).gone
    }

    pub fn load(&self) -> usize {
        lock::lock(&self.desk).load()
    }

    fn is_up(&self) -> bool {
        lock::lock(&self.desk).up
    }

    pub fn look(&self) {
        self.sleeper.notify();
    }

    fn give(&self, job: &Arc<Job>) -> bool {
        {
            let mut desk = lock::lock(&self.desk);
            if desk.gone {
                return false;
            }
            job.given.store(true, Ordering::Release);
            desk.next.push_back(job.clone());
        }

        self.look();
        true
    }

    fn job(self: Arc<Self>) -> Arc<Job> {
        let app = self.app.clone();
        let page = self.clone();
        let parts = Parts {
            run: Box::new(move || {
                Box::pin(async move {
                    let left = self.serve().await;
                    Box::new(move |free: Box<dyn FnOnce(LeftThere)>| free(left)) as Finish
                })
            }),
            lost: Box::new(move |lost, _| page.lost(lost)),
        };

        Arc::new(Job {
            name: "aktor tasks".into(),
            app: Some(app),
            work: None,
            place: Place::Own,
            given: AtomicBool::new(false),
            parts: lock::new(Some(parts)),
        })
    }

    async fn serve(self: &Arc<Self>) -> LeftThere {
        lock::lock(&self.desk).up = true;
        let left = Rc::new(Cell::new(LeftThere::Nothing));

        loop {
            let armed = self.sleeper.arm();
            let next = lock::lock(&self.desk).next.pop_front();
            if let Some(job) = next {
                self.start(job, &left);
                continue;
            }

            if self.leaves(false) {
                break;
            }
            if self.load() != 0 {
                armed.next().await;
                continue;
            }

            let idle = {
                let (looked, late) = (pin!(armed.next()), pin!(browser_sleep(IDLE)));
                match select(looked, late).await {
                    Either::Left(_) => false,
                    Either::Right(_) => true,
                }
            };
            if self.leaves(idle) {
                break;
            }
        }
        left.get()
    }

    /// When this says true nobody can give it a task anymore.
    fn leaves(&self, idle: bool) -> bool {
        let app_closes = || self.app.upgrade().is_none_or(|app| app.is_stopping());
        let wants = idle || app_closes();

        let mut desk = lock::lock(&self.desk);
        let leaves = desk.load() == 0 && (wants || desk.retires);
        desk.gone |= leaves;
        leaves
    }

    fn start(self: &Arc<Self>, job: Arc<Job>, left: &Rc<Cell<LeftThere>>) {
        let id = next_id();
        lock::lock(&self.desk)
            .running
            .insert(id, Taken::Starts(job.clone()));

        let (host, left) = (self.clone(), left.clone());
        spawn_local(async move {
            let parts = lock::lock(&job.parts).take();
            drop(job);
            // Somebody stopped it before its first poll.
            let Some(Parts { run, lost }) = parts else {
                host.done(id);
                return;
            };
            let started = lock::lock(&host.desk).running.insert(id, Taken::Runs(lost));
            drop(started);
            let finish = run().await;

            let ours = host.clone();
            finish(Box::new(move |now| match now {
                LeftThere::Nothing => {}
                LeftThere::Failed if left.get() == LeftThere::Broken => {}
                LeftThere::Failed => left.set(now),
                LeftThere::Broken => {
                    left.set(now);
                    lock::lock(&ours.desk).retires = true;
                }
            }));

            host.done(id);
        });
    }

    fn done(&self, id: u32) {
        let done = lock::lock(&self.desk).running.remove(&id);
        drop(done);
        self.look();
    }

    fn lost(&self, lost: Lost) {
        let (next, running) = {
            let mut desk = lock::lock(&self.desk);
            desk.gone = true;
            (
                core::mem::take(&mut desk.next),
                core::mem::take(&mut desk.running),
            )
        };

        // Each of these runs somebody's `end`, and the others still have to hear it.
        let mut waits = Vec::new();
        for taken in running.into_values() {
            match taken {
                Taken::Starts(job) => waits.push(job),
                Taken::Runs(tell) => contain(|| tell(lost.clone(), None)),
            }
        }
        for job in waits.into_iter().chain(next) {
            contain(|| match (&lost, job.place) {
                // This job never started, so it can go to another worker.
                (Lost::Trapped(_), Place::Shared(workers)) => share(job, workers),
                (Lost::Trapped(_), Place::Own) | (Lost::Unstarted | Lost::NoWorker(_), _) => {
                    job.lose(lost.clone());
                }
            });
        }
    }
}
impl HostDesk {
    fn load(&self) -> usize {
        self.next.len() + self.running.len()
    }
}

fn contain(tell: impl FnOnce()) {
    if let Err(panics) = caught(tell) {
        let what = crate::AktorWhat::Task;
        let said = (Verdict::panicked(&panics), lines(&panics));
        tell_open(String::new(), what, None, said);
    }
}
