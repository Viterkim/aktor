#[cfg(aktor_instant)]
use crate::AktorInstant;
use crate::AktorNext;
use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, ready},
};

#[derive(Debug)]
pub struct Turns<Timer> {
    pub due: bool,
    pub next: AktorNext,
    timer: Option<Timer>,
    #[cfg(aktor_instant)]
    armed: Option<AktorInstant>,
}
impl<Timer: Future<Output = ()> + Unpin> Turns<Timer> {
    pub fn new(due: bool) -> Self {
        Self {
            due,
            next: AktorNext::AfterCall,
            timer: None,
            #[cfg(aktor_instant)]
            armed: None,
        }
    }

    /// Only poll this when no call waits.
    pub fn poll(
        &mut self,
        cx: &mut Context<'_>,
        #[cfg(aktor_instant)] wait_until: impl FnOnce(AktorInstant) -> Timer,
    ) -> Poll<()> {
        if self.next == AktorNext::Now {
            return Poll::Ready(());
        }
        if self.next == AktorNext::AfterCall {
            return Poll::Pending;
        }

        #[cfg(aktor_instant)]
        if let AktorNext::At(at) = self.next
            && (self.timer.is_none() || self.armed != Some(at))
        {
            self.timer = Some(wait_until(at));
            self.armed = Some(at);
        }
        let Some(timer) = &mut self.timer else {
            return Poll::Pending;
        };
        ready!(Pin::new(timer).poll(cx));

        self.timer = None;
        Poll::Ready(())
    }
}
