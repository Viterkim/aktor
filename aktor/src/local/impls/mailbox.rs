use super::*;
#[cfg(aktor_cross_core)]
use crate::report::LastInputLost;
use crate::{
    AktorPhase,
    report::{PushWatch, Stuck},
};
use core::{future::poll_fn, task::Context};

pub(super) enum Incoming {
    Local(Message),
    #[cfg(aktor_cross_core)]
    CrossCore(crate::cross_core::Message),
}
impl Incoming {
    pub fn parts(&self) -> (AktorOperation, &dyn Job) {
        match self {
            Self::Local(message) => (message.operation, &*message.job),
            #[cfg(aktor_cross_core)]
            Self::CrossCore(message) => (message.operation, &*message.job),
        }
    }

    pub fn operation(&self) -> AktorOperation {
        self.parts().0
    }
}

pub(super) enum Next {
    Call(Incoming),
    Turn,
    Closed,
}

struct OwnerWait<'a>(&'a Cell<Option<Rc<Theirs>>>);
impl Drop for OwnerWait<'_> {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

impl Shared {
    pub(super) fn batch_size(&self) -> u8 {
        #[cfg(aktor_cross_core)]
        if self.cross_core.is_some() {
            return 1;
        }

        32
    }

    pub(super) async fn next(
        &self,
        wake: &mut Option<Rc<Theirs>>,
        hooks: &hooks::CallHooks<dyn Any>,
        turns: &mut hooks::LocalTurns,
        #[cfg(aktor_cross_core)] cursor: &mut usize,
    ) -> Next {
        let waiting = OwnerWait(&self.owner_waker);
        let mut call = |cx: &mut Context<'_>| {
            #[cfg(aktor_cross_core)]
            if let Some(inbox) = &self.cross_core {
                if self.is_cut() || self.completion.lost.get() {
                    return Poll::Ready(None);
                }
                return self.poll_cross_core(inbox, &hooks.intervals, cursor, cx);
            }

            let next = self.try_next();
            if next.is_ready() {
                return next;
            }

            if let Some(owner) = wake.as_ref()
                && owner.is(cx.waker())
            {
                waiting.0.set(Some(owner.clone()));
                return Poll::Pending;
            }

            let owner = Rc::new(Theirs::of(cx));
            waiting.0.set(Some(owner.clone()));
            *wake = Some(owner);

            self.try_next()
        };

        poll_fn(|cx| match call(cx) {
            Poll::Ready(Some(message)) => Poll::Ready(Next::Call(message)),
            Poll::Ready(None) => Poll::Ready(Next::Closed),
            Poll::Pending => hooks.poll_turn(turns, cx).map(|()| Next::Turn),
        })
        .await
    }

    fn try_next(&self) -> Poll<Option<Incoming>> {
        if self.is_cut() || self.completion.lost.get() {
            return Poll::Ready(None);
        }

        let mut queue = self.queue.borrow_mut();
        let message = queue.pop_front();
        queue.watch.running = message.as_ref().map(|message| message.operation);
        drop(queue);

        match message {
            Some(message) => Poll::Ready(Some(Incoming::Local(message))),
            None if !self.is_open() => Poll::Ready(None),
            None => Poll::Pending,
        }
    }

    #[cfg(aktor_cross_core)]
    fn poll_cross_core(
        &self,
        inbox: &crate::cross_core::Inbox,
        intervals: &hooks::Intervals,
        cursor: &mut usize,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Incoming>> {
        use crate::cross_core::Received;

        let due = match intervals {
            hooks::Intervals::OnOwner(timers) => (0..timers.len()).find_map(|offset| {
                let index = (*cursor + offset) % timers.len();
                let timer = &timers[index];
                timer.due(cx).then_some((index, timer))
            }),
            hooks::Intervals::Tasks(_) => None,
        };

        inbox.poll(due).map(|next| match next {
            Received::Call(message) => Some(Incoming::CrossCore(message)),
            Received::Interval((index, timer)) => {
                *cursor = index + 1;
                Some(Incoming::Local(Message {
                    operation: AktorOperation::INTERVAL,
                    job: timer.clone(),
                }))
            }
            Received::Closed => {
                self.close();
                None
            }
        })
    }

    pub fn has_work(&self) -> bool {
        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            return inbox.has_work();
        }

        !self.queue.borrow().is_empty()
    }

    pub(super) fn watch<T>(&self, action: impl FnOnce(&mut PushWatch) -> T) -> T {
        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            return inbox.watch(action);
        }

        action(&mut self.queue.borrow_mut().watch)
    }

    pub(super) fn finished(&self) {
        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            return inbox.finished();
        }

        self.queue.borrow_mut().watch.finished();
        #[cfg(any(aktor_task, aktor_browser_local))]
        if self.piled_up.replace(false)
            && let Some((_, _, group)) = &*self.completion.group.borrow()
        {
            group.stop_asking();
        }
    }

    pub(in crate::local) fn stuck(&self, stuck: Stuck) {
        let failure = er_new!(AktorPhase::Runner, stuck);
        let delivery = self.completion.record_cause(failure);
        self.lost(Some(delivery.0));
        self.close();
    }

    pub(super) fn poll_work<T>(
        &self,
        cx: &mut Context<'_>,
        step: impl FnOnce(&mut Context<'_>) -> T,
    ) -> (bool, T) {
        #[cfg(aktor_cross_core)]
        if let Some(inbox) = &self.cross_core {
            let (ticks, stuck) = inbox.begin_poll(cx);
            if let Some(stuck) = stuck {
                self.stuck(stuck);
            }

            let result = step(cx);
            inbox.end_poll();
            return (ticks, result);
        }

        let ticks = self.queue.borrow_mut().watch.turns();
        self.polling.set(true);
        let result = step(cx);
        self.polling.set(false);
        (ticks, result)
    }

    #[cfg(aktor_cross_core)]
    pub(super) fn report_lost_inputs(&self, inputs: alloc::vec::Vec<AktorOperation>) {
        for operation in inputs {
            let lost = LastInputLost::stopped();
            let failure = er_new!(operation.phase(), lost);
            self.completion
                .record_cause(failure.er_at(operation.caller));
        }
    }
}
