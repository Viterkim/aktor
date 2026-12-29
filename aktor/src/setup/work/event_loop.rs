use super::{
    running::{Ended, Outcome, WorkCut},
    *,
};
use crate::{
    AktorAt,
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
}
impl<F> EventLoop<F> {
    pub fn new(work: Arc<Work>, body: F) -> Self {
        Self {
            body: Some(body),
            cut: work.until_cut(),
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
        self.work.mark_returned();
        self.work.finish_callbacks().await;

        let mut outcome = Outcome::new(ended);
        let _inside = self.work.enter();
        outcome.drop_catching(self.body.take());
        outcome
    }
}
impl<F: Future<Output = Returned> + Unpin> Future for EventLoop<F> {
    type Output = Ended;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Ended> {
        let this = self.get_mut();
        if !this.work.has_run() && !this.work.try_start() {
            return Poll::Ready(Ended::Cut(WorkCut::StoppedBeforeItRan));
        }
        let cut = Pin::new(&mut this.cut).poll(cx).is_ready();
        #[cfg(target_family = "wasm")]
        if this.work.stop.is_stopping() {
            this.work.run_callbacks();
        }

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
            #[cfg(all(aktor_dedicated, panic = "unwind"))]
            Err(payload) if payload.is::<crate::work::NoAnswer>() => {
                Ended::Cut(WorkCut::DependencyClosed)
            }
            Err(payload) => Ended::Panicked(payload),
            Ok(Poll::Pending) if cut => Ended::Cut(match this.work.at_stop {
                AktorAtStop::CanBeCut | AktorAtStop::MustStart | AktorAtStop::CantStop => {
                    WorkCut::Stopped
                }
                AktorAtStop::MustFinish => WorkCut::StillWorkingAtGrace,
            }),
            Ok(Poll::Pending) => return Poll::Pending,
        })
    }
}
impl<F> Drop for EventLoop<F> {
    fn drop(&mut self) {
        // On runtime cancellation the body has to drop before `Running` calls `end`.
        let body = self.body.take();
        if body.is_some() {
            self.work.mark_returned();
            let _inside = self.work.enter();
            self.work.contain(AktorAt::Drop, || drop(body));
        }
    }
}
