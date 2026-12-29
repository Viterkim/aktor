use super::*;
use crate::{AktorAt, AktorFailureInput, AktorFailureSource, StopCause, executor, work::Work};
use er::*;

pub struct Dropped {
    since: Instant,
    in_async_code: Option<String>,
    by: Option<Arc<Work>>,
}

#[derive(Er)]
struct DroppedInAsyncCode {
    thread: String,
    stood_still: Duration,
}

impl AktorKillSwitch {
    pub fn close_and_wait(&self) {
        let current = Work::current_context().filter(|work| work.is_in(self));
        let thread = std::thread::current();
        {
            let mut state = self.control.lock();
            if state.callback_thread == Some(thread.id()) {
                return;
            }

            let in_async_code = executor::in_async_code()
                .then(|| thread.name().unwrap_or("without a name").to_owned());
            state.dropped = Some(Dropped {
                since: Instant::now(),
                in_async_code,
                by: current.clone(),
            });
        }

        self.stop_with(StopCause::Requested);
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
        }) = self.dropped.take()
        else {
            return;
        };

        if let Some(work) = by {
            let message = "it dropped the runner it's in itself, so nobody waited for it there";
            self.note(er_new!(work.source(AktorAt::Body), message).er_at(work.caller));
        }

        if let Some(thread) = in_async_code {
            let started = self.report.start_location(self.report.root);
            let stood_still = since.elapsed();
            let note = er_new!(
                AktorFailureSource::Runner,
                DroppedInAsyncCode {
                    thread,
                    stood_still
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
