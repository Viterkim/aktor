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
        let own = Work::here().filter(|work| work.is_in(self));
        let thread = std::thread::current();
        {
            let mut state = self.control.lock();
            // `on_close` runs on this very thread, so waiting for the close would wait for ourselves.
            if state.told_on == Some(thread.id()) {
                return;
            }

            let in_async_code = executor::in_async_code().then(|| {
                let name = thread.name().unwrap_or("without a name");
                name.to_owned()
            });
            state.dropped = Some(Dropped {
                since: Instant::now(),
                in_async_code,
                by: own.clone(),
            });
        }

        self.stop_with(StopCause::Requested);
        match own {
            Some(own) => executor::aktor_block_on(self.others_over(&own)),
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
        let root = self.report.root;
        let started = self.report.started_at.iter().find(|(id, _)| *id == root);
        let started = started.map(|(_, line)| *line);

        if let Some(work) = by {
            let own = "it dropped the runner it's in itself, so nobody waited for it there";
            let trouble = er_new!(work.source(AktorAt::Body), own).er_at(work.caller);
            self.note(trouble);
        }
        if let Some(thread) = in_async_code {
            let stood_still = since.elapsed();
            let trouble = er_new!(
                AktorFailureSource::Runner,
                DroppedInAsyncCode {
                    thread,
                    stood_still
                }
            );
            self.note(match started {
                Some(line) => trouble.er_at(line),
                None => trouble,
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
