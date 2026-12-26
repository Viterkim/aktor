use super::{
    running::{Ended, Outcome, WorkCut},
    *,
};
use crate::{
    AktorAt,
    group::turns::Turning,
    panic::catch,
    turn::{Turn, poll_turn},
    work::UntilCut,
};
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

pub struct EventLoop<F> {
    body: Option<F>,
    work: Arc<Work>,
    cut: UntilCut,
    turn: Turn,
    turning: Option<Turning>,
}
impl<F> EventLoop<F> {
    pub fn new(work: Arc<Work>, body: F) -> Self {
        work.turns.starts();

        Self {
            body: Some(body),
            cut: work.until_cut(),
            turning: None,
            work,
            turn: Turn::default(),
        }
    }

    #[cfg(aktor_tokio)]
    pub fn unstarted(mut self) -> Option<F> {
        self.body.take()
    }

    pub async fn run(mut self) -> Outcome
    where
        F: Future<Output = Returned> + Unpin,
    {
        let ended = (&mut self).await;
        self.work.callbacks_done().await;

        let mut outcome = Outcome::new(ended, self.turn.quit);
        let _inside = self.work.enter();
        outcome.drops(self.body.take());
        outcome
    }
}
impl<F: Future<Output = Returned> + Unpin> Future for EventLoop<F> {
    type Output = Ended;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Ended> {
        let this = self.get_mut();
        let turning = this.turning.take();
        let mut turning = turning.unwrap_or_else(|| Turning::new(this.work.turns.clone()));
        let ended = turning.poll(cx, |cx| this.step(cx));

        turning.turns.ends(ended.is_ready());
        this.turning = Some(turning);
        ended
    }
}
impl<F> EventLoop<F> {
    fn step(&mut self, cx: &mut Context<'_>) -> Poll<Ended>
    where
        F: Future<Output = Returned> + Unpin,
    {
        let this = self;
        if !this.work.has_run() {
            if this.work.stopped_early() {
                return Poll::Ready(Ended::Cut(WorkCut::StoppedBeforeItRan));
            }
            this.work.runs();
        }
        let cut = Pin::new(&mut this.cut).poll(cx).is_ready();
        #[cfg(target_family = "wasm")]
        if this.work.stop.is_stopping() {
            this.work.run_callbacks();
        }

        // At the cut the body gets one more poll. A bell wait tells it `Stopped` then, and everything up to its next
        // await still runs.
        let polled = {
            let _inside = this.work.enter();
            let Some(body) = &mut this.body else {
                crate::message::consumed();
            };
            let stop = &this.work.stop;
            catch(|| poll_turn(cx, Pin::new(body), &mut this.turn, || stop.is_stopping()))
        };

        Poll::Ready(match polled {
            Ok(Poll::Ready(Some(output))) => Ended::Returned(output),
            Ok(Poll::Ready(None)) => Ended::Cut(WorkCut::DependencyClosed),
            Err(payload) => Ended::Panicked(payload),
            Ok(Poll::Pending) if cut => Ended::Cut(match this.work.at_stop {
                AktorAtStop::CanBeCut | AktorAtStop::CantStop => WorkCut::Stopped,
                AktorAtStop::MustFinish => WorkCut::StillWorkingAtGrace,
            }),
            Ok(Poll::Pending) => return Poll::Pending,
        })
    }
}
impl<F> Drop for EventLoop<F> {
    fn drop(&mut self) {
        // It's only still here when the runtime dropped us. Whoever holds the `Running` tells that the work is over.
        let body = self.body.take();
        if body.is_some() {
            let _inside = self.work.enter();
            self.work.contain(AktorAt::Drop, || drop(body));
        }
    }
}
