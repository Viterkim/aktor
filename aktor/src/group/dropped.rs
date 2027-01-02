use super::*;
use crate::{AktorAt, AktorFailureInput, AktorFailureSource, StopCause, executor, work::Work};
use er::*;

pub struct Dropped {
    since: Instant,
    in_async_code: Option<String>,
    by: Option<Arc<Work>>,
    shared: bool,
}

#[derive(Er)]
struct DroppedInAsyncCode {
    thread: String,
    blocked_for: Duration,
}

impl AktorKillSwitch {
    pub fn close_and_wait(&self) {
        let current = Work::current_context().filter(|work| work.is_in(self));
        let thread = std::thread::current();
        let shared;
        {
            let mut state = self.control.lock();
            if state.callback_thread == Some(thread.id()) {
                return;
            }

            shared = state.workers.contains(thread.id());
            let in_async_code = (!shared && executor::in_async_code())
                .then(|| thread.name().unwrap_or("without a name").to_owned());
            state.dropped = Some(Dropped {
                since: Instant::now(),
                in_async_code,
                by: current.clone(),
                shared,
            });
        }

        self.stop_with(StopCause::Requested);
        if shared {
            return;
        }
        match current {
            Some(work) => executor::aktor_block_on(self.wait_for_other_work(&work)),
            None => executor::aktor_block_on(async { drop(self.closed_for_main().await) }),
        }
    }
}

impl State {
    pub fn report_drop(&mut self) {
        let Some(Dropped {
            since,
            in_async_code,
            by,
            shared,
        }) = self.dropped.take()
        else {
            return;
        };

        if shared {
            let message = "A task worker dropped its runner. Waiting here would block the other tasks on this worker, so Drop only requested a stop";
            self.note(er_new!(AktorFailureSource::Runner, message));
        } else if let Some(work) = by {
            let message =
                "a thread or task dropped its own runner. Drop only waited for other work";
            self.note(er_new!(work.source(AktorAt::Body), message).er_at(work.caller));
        }

        if let Some(thread) = in_async_code {
            let started = self.report.start_location(self.report.root);
            let blocked_for = since.elapsed();
            let note = er_new!(
                AktorFailureSource::Runner,
                DroppedInAsyncCode {
                    thread,
                    blocked_for
                }
            );
            self.note(match started {
                Some(line) => note.er_at(line),
                None => note,
            });
        }
    }

    fn note(&mut self, tree: ErTree<AktorFailureSource<()>>) {
        self.report.record(AktorFailureInput {
            tree,
            uncounted: Some(crate::Uncounted::Note),
            known: None,
        });
    }
}
