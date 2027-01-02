use super::{Active, WeakKill, Work, impls::worker, lock};
use crate::{
    ActorId, AktorFailure, AktorWhat,
    group::failures::FailureReport,
    js::JsData,
    report::{Verdict, text},
};
use std::{collections::BTreeMap, sync::Arc};
use wasm_bindgen::JsValue;

pub(crate) struct Crash {
    pub error: JsData,
    notice: lock::Mutex<Notice>,
    pub(super) idle: bool,
    id: u32,
    origin: Option<ActorId>,
    pub panicked_task: Option<String>,
    cause: String,
    others: String,
}

struct Notice {
    report: FailureReport,
    in_callbacks: bool,
    apps: Vec<Recipient>,
}

struct Recipient {
    app: Option<WeakKill>,
    claimed: bool,
    pending: Option<Arc<Work>>,
}

impl Crash {
    pub(super) fn new(id: u32, thrown: &JsValue, local: &[Arc<Work>]) -> Self {
        let error = JsData::from(thrown.clone());
        let (active, has_owner) = worker(id).map_or((None, false), |worker| {
            let mut state = worker.state.guard();
            (state.active.take(), state.on_lost.is_some())
        });
        let host = matches!(active, Some(Active::Host(_)));
        let mut tasks = match active {
            Some(Active::Host(host)) => host.running(),
            Some(Active::Task(task)) => vec![task],
            None => Vec::new(),
        };
        tasks.extend_from_slice(local);
        let idle = tasks.is_empty() && (!has_owner || host);
        tasks.retain(|task| !task.is_settled());

        let failed = error.panic.as_ref().and_then(|_| {
            let task = js_sys::Reflect::get(thrown, &"task".into())
                .ok()?
                .as_f64()?;
            tasks.iter().find(|work| work.id.0 == task as usize)
        });
        let origin = failed.map(|task| task.id);
        let cause = cause(&error, failed.map(Arc::as_ref));
        let others = others(&tasks, origin);

        let report = if let Some(work) = failed {
            let failure = work.trap_failure(error.clone());
            let failure = if let Some(previous) = work
                .end_started()
                .then(|| work.report())
                .filter(|report| !report.is_empty())
            {
                failure.er_add(previous)
            } else {
                failure
            };
            let tree = text(failure.er_snapshot());
            work.failure_report((
                Verdict::from(&error),
                format!("{cause}{others}\n\nBrowser worker {id}\n{tree}"),
            ))
        } else {
            let failure = AktorFailure::new(
                format!("browser worker {id}"),
                AktorWhat::Thread,
                None,
                Verdict::from(&error),
            );
            let mut report = format!("{cause}{others}\n\nBrowser worker {id}\n{error}");
            for task in tasks.iter().filter(|task| task.end_started()) {
                let previous = task.report();
                if !previous.is_empty() {
                    report.push_str(&format!("\n\nEarlier failure in {}\n{previous}", task.name));
                }
            }
            (failure, report)
        };

        Self {
            error,
            notice: lock::new(Notice {
                report,
                in_callbacks: true,
                apps: Vec::new(),
            }),
            idle,
            id,
            origin,
            panicked_task: failed.map(|task| task.name.clone()),
            cause,
            others,
        }
    }

    pub(crate) fn take_report(&self, app: usize) -> Option<String> {
        let mut notice = self.notice.guard();
        if core::mem::replace(&mut notice.apps[app].claimed, true) {
            return None;
        }
        Some(notice.report.1.clone())
    }

    pub(crate) fn unread(&self, app: usize, work: &Arc<Work>) {
        let mut notice = self.notice.guard();
        if notice.in_callbacks {
            // A local task can finish before the page learns which pump needs to show the crash.
            notice.apps[app].pending.get_or_insert_with(|| work.clone());
            return;
        }

        if core::mem::replace(&mut notice.apps[app].claimed, true) {
            return;
        }
        let report = notice.report.clone();
        drop(notice);
        work.report_to_app(report);
    }

    pub(super) fn finish(&self) {
        let pending = {
            let mut notice = self.notice.guard();
            notice.in_callbacks = false;
            notice
                .apps
                .iter_mut()
                .enumerate()
                .filter_map(|(app, recipient)| Some((app, recipient.pending.take()?)))
                .collect::<Vec<_>>()
        };
        for (app, work) in pending {
            self.unread(app, &work);
        }
    }

    fn recipient(&self, work: &Work) -> usize {
        // A task can start BrowserLocal work owned by another app on the same worker.
        let owner = work.report_owner();
        let mut notice = self.notice.guard();
        let apps = &mut notice.apps;
        if let Some(index) = apps
            .iter()
            .position(|recipient| match (owner, &recipient.app) {
                (Some(owner), Some(app)) => owner.same_group(app),
                (None, None) => true,
                _ => false,
            })
        {
            return index;
        }
        apps.push(Recipient {
            app: owner.cloned(),
            claimed: false,
            pending: None,
        });
        apps.len() - 1
    }

    pub(crate) fn report(self: &Arc<Self>, work: &Work) -> JsData {
        let panicked = self.origin == Some(work.id);
        let _ = work.worker_crash.set(crate::AktorWorkerCrash {
            id: self.id,
            panicked,
            app: self.recipient(work),
            crash: self.clone(),
        });

        if !panicked && self.error.panic.is_some() {
            let reason = match &self.panicked_task {
                Some(name) => format!("when {name} panicked"),
                None => format!("after a panic\n{}", self.error.message),
            };
            return JsData::message(format!("Browser worker {} stopped {reason}", self.id));
        }
        self.error.clone()
    }

    pub(crate) fn describe(&self, id: ActorId, tree: &str) -> String {
        // Copying the full list into every answer can exhaust the page's memory.
        if self.origin == Some(id) {
            format!(
                "{}{}\n\nBrowser worker {}\n{tree}",
                self.cause, self.others, self.id
            )
        } else if self.origin.is_none() {
            format!("{}\n\nBrowser worker {}\n{tree}", self.cause, self.id)
        } else {
            format!(
                "{}\nThis task stopped with browser worker {}.\n\n{tree}",
                self.cause, self.id
            )
        }
    }
}

fn cause(error: &JsData, failed: Option<&Work>) -> String {
    match failed {
        Some(task)
            if let Some(at) = error.panic.as_ref().and_then(|panic| panic.at.as_ref())
                && let Some(message) =
                    error.message.strip_prefix(&format!("panicked at {at}: ")) =>
        {
            format!(
                "{} panicked at {}:{}\n{message}",
                task.name, at.file, at.line
            )
        }
        Some(task) => format!("{} {}", task.name, error.message),
        None => format!("A browser worker crashed.\n{}", error.message),
    }
}

fn others(tasks: &[Arc<Work>], origin: Option<ActorId>) -> String {
    let mut names = BTreeMap::new();
    for task in tasks {
        if Some(task.id) != origin {
            *names.entry(&task.name).or_insert(0) += 1;
        }
    }
    let mut others = String::new();
    if !names.is_empty() {
        others.push_str(if origin.is_some() {
            "\nAlso stopped, "
        } else {
            "\nStopped, "
        });
        for (index, (name, count)) in names.into_iter().enumerate() {
            if index > 0 {
                others.push_str(", ");
            }
            others.push_str(name);
            if count > 1 {
                others.push_str(&format!(" ({count})"));
            }
        }
    }

    others
}
