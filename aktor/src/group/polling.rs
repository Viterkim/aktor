use super::{Ordering, State};
use crate::{ActorId, AktorExecution, OwnerExit};

impl State {
    fn is_polling(&self, id: ActorId) -> bool {
        self.polling
            .get(&id)
            .is_some_and(|polling| polling.load(Ordering::Acquire))
    }

    fn is_local(&self, id: ActorId) -> bool {
        use AktorExecution::*;

        self.report.actors.iter().any(|actor| {
            actor.id == id && matches!(actor.kind, TokioLocal | BrowserLocal | BevyLocal)
        })
    }

    pub fn past_grace(&mut self, id: ActorId) {
        // An idle local actor may only be waiting for another one to give their thread back.
        if self.is_polling(id) || !self.is_local(id) {
            self.report.past_grace(id);
        }
    }

    pub fn left_running(&mut self, unsettled: &[ActorId], publisher_lost: bool) {
        let mut stuck: Vec<_> = unsettled
            .iter()
            .filter(|id| {
                self.is_polling(**id)
                    || self.report.actors.iter().any(|actor| {
                        actor.id == **id && actor.kind == AktorExecution::BrowserWebWorker
                    })
            })
            .collect();
        if stuck.is_empty() && !publisher_lost {
            // In the browser we share the thread with local actors, so none of them can still be running here.
            let mut unknown = unsettled.iter();
            stuck.extend(
                unknown.find(|id| cfg!(not(target_family = "wasm")) || !self.is_local(**id)),
            );
        }

        for id in unsettled {
            if stuck.contains(&id) {
                let exit = match self.owner_deadlines.get(id) {
                    Some(None) => OwnerExit::LeftRunningBeforeEnd,
                    _ => OwnerExit::LeftRunning,
                };
                self.report.set_exit(*id, exit);
                if self.is_local(*id) {
                    self.report.past_grace(*id);
                }
            } else if let Some(actor) = self.report.actor_mut(*id)
                && actor.retirement() == Some(OwnerExit::StillRunning)
            {
                self.report.set_exit(*id, OwnerExit::Terminated);
            }
        }
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl super::AktorKillSwitch {
    pub async fn polled<F: Future>(&self, future: F) -> F::Output {
        use super::Instant;

        let id = self.actor_id();
        let polling = super::Arc::new(super::AtomicBool::new(false));
        self.control.lock().polling.insert(id, polling.clone());

        let mut future = Box::pin(future);
        core::future::poll_fn(|cx| {
            let began = self.is_stopping().then(Instant::now);
            polling.store(true, Ordering::Release);
            let output = future.as_mut().poll(cx);

            if let Some(stopped) = self.control.stopping.get() {
                let blocked = Instant::now().saturating_duration_since(began.unwrap_or(*stopped));
                let mut state = self.control.lock();
                if blocked > self.grace() && state.is_local(id) {
                    state.report.past_grace(id);
                }
            }
            // A thread local destructor can still block the thread after the last poll.
            polling.store(output.is_ready(), Ordering::Release);
            output
        })
        .await
    }
}
