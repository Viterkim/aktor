#[cfg(any(aktor_dedicated, aktor_browser_local))]
use super::{
    AktorKillSwitch, Arc, Future, Instant, Pin,
    turns::{Turning, Turns},
};
use super::{EndTime, EndTurn, State};
use crate::{ActorId, AktorExecution, OwnerExit};
#[cfg(any(aktor_dedicated, aktor_browser_local))]
use core::task::{Context, Poll};

impl State {
    pub fn is_polling(&self, id: ActorId) -> bool {
        self.polling.get(id).is_some_and(|turns| turns.is_polling())
    }

    pub fn is_local(&self, id: ActorId) -> bool {
        use AktorExecution::*;

        self.report.actors.iter().any(|actor| {
            actor.id == id && matches!(actor.kind, TokioLocal | BrowserLocal | BevyLocal)
        })
    }

    fn shares_thread(&self, id: ActorId) -> bool {
        use AktorExecution::*;

        self.is_local(id)
            || self
                .report
                .actors
                .iter()
                .any(|actor| actor.id == id && matches!(actor.kind, TokioTask | BevyTask))
    }

    pub fn is_worker(&self, id: ActorId) -> bool {
        let mut actors = self.report.actors.iter();
        actors.any(|actor| actor.id == id && actor.kind == AktorExecution::BrowserWebWorker)
    }

    pub fn end_time(&self, id: ActorId) -> Option<EndTime> {
        match self.owner_turns.get(id)? {
            EndTurn::Taken(time) => Some(*time),
            EndTurn::Open { .. } | EndTurn::Closed => None,
        }
    }

    pub fn took_turn(&self, id: ActorId) -> bool {
        self.end_time(id).is_some()
    }

    pub fn past_grace(&mut self, id: ActorId) {
        // An idle actor may only be waiting for another actor that holds their thread. A task that got to its `end` had
        // the thread already.
        let waits = self.is_local(id) || (self.shares_thread(id) && !self.took_turn(id));
        let held = || {
            let mut others = self.polling.0.iter().map(|(other, _)| *other);
            others.any(|other| self.is_polling(other) && self.shares_thread(other))
        };
        if waits && !self.is_polling(id) && held() {
            return;
        }

        self.report.past_grace(id);
    }

    pub fn left_running(&mut self, unsettled: &[ActorId], publisher_lost: bool) {
        let mut stuck: Vec<_> = unsettled
            .iter()
            .filter(|id| self.is_polling(**id) || self.is_worker(**id))
            .collect();
        if stuck.is_empty() && !publisher_lost {
            // In the browser we share the thread with local actors, so none of them can still be running here.
            let mut unknown = unsettled.iter();
            stuck.extend(
                unknown.find(|id| cfg!(not(target_family = "wasm")) || !self.is_local(**id)),
            );
        }

        for id in unsettled {
            let Some((init, exit)) = self
                .report
                .actor_mut(*id)
                .map(|actor| (actor.init, actor.retirement()))
            else {
                continue;
            };
            let missed_end = init.has_end() && !self.took_turn(*id);

            if stuck.contains(&id) {
                let exit = if missed_end {
                    OwnerExit::LeftRunningBeforeEnd
                } else {
                    OwnerExit::LeftRunning
                };
                self.report.set_exit(*id, exit);
                if self.is_local(*id) {
                    self.report.past_grace(*id);
                }
            } else if exit == Some(OwnerExit::StillRunning) {
                let exit = if missed_end {
                    OwnerExit::EndNotStarted
                } else {
                    OwnerExit::Terminated
                };
                self.report.set_exit(*id, exit);
            }
        }
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
pub struct Polls {
    id: ActorId,
    turning: Turning,
}
#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl Polls {
    #[inline]
    pub fn poll<T>(
        &mut self,
        kill: &AktorKillSwitch,
        cx: &mut Context<'_>,
        poll: impl FnOnce(&mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        let began = kill.is_stopping().then(Instant::now);
        let output = self.turning.poll(cx, poll);

        if let Some(stopped) = kill.control.stopping.get() {
            let blocked = Instant::now().saturating_duration_since(began.unwrap_or(*stopped));
            let mut state = kill.control.lock();
            if blocked > kill.grace() && state.is_local(self.id) {
                state.report.past_grace(self.id);
            }
        }
        // An actor with a thread of its own can still block in a thread local destructor after the last poll. A local
        // one gave the thread back.
        let blocks = output.is_ready() && !kill.control.lock().shares_thread(self.id);
        self.turning.turns.ends(blocks);
        output
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl AktorKillSwitch {
    pub fn polls(&self) -> Polls {
        let turns = self.turns();
        turns.starts();

        Polls {
            id: self.actor_id(),
            turning: Turning::new(turns),
        }
    }

    pub(crate) fn turns(&self) -> Arc<Turns> {
        let id = self.actor_id();
        let mut state = self.control.lock();
        if let Some(turns) = state.polling.get(id) {
            return turns.clone();
        }

        let turns = Arc::new(Turns::new(self.grace()));
        state.polling.insert(id, turns.clone());
        turns
    }

    pub async fn polled<F: Future>(&self, mut future: Pin<Box<F>>) -> F::Output {
        let mut polls = self.polls();

        core::future::poll_fn(|cx| polls.poll(self, cx, |cx| future.as_mut().poll(cx))).await
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
shows! {
    [] Polls;
}
