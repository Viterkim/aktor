use super::*;
use crate::{
    local::{AktorLocal, AktorLocalRequest, hooks::IntervalCallback},
    operation::AktorOperation,
};
use alloc::rc::{Rc, Weak};
use core::cell::RefCell;

pub struct LocalInterval<S> {
    pub every: Duration,
    pub callback: Weak<RefCell<Option<Box<dyn AktorIntervalLogic<S>>>>>,
}
impl<S: 'static> LocalInterval<S> {
    pub async fn tick(&self, handle: &AktorLocal<S>) -> bool {
        let callback = self.callback.clone();
        let request = AktorLocalRequest::new(
            handle,
            AktorOperation::INTERVAL,
            async move |state: &mut S, ()| {
                let Some(callback) = callback.upgrade() else {
                    return;
                };
                let work = callback.borrow_mut().take();

                if let Some(mut work) = work {
                    work.run(state).await;
                    *callback.borrow_mut() = Some(work);
                }
            },
            (),
        );

        request.run_interval().await
    }
}

pub struct LocalIntervals<S> {
    pub scheduled: Vec<LocalInterval<S>>,
    pub retained: Vec<IntervalCallback<S>>,
}
impl<S: 'static> LocalIntervals<S> {
    pub fn new<Kind: AktorMode<Interval<S> = dyn AktorIntervalLogic<S>>>(
        intervals: Vec<AktorInterval<S, Kind>>,
    ) -> Self {
        let mut retained = Vec::new();
        let scheduled = intervals
            .into_iter()
            .map(|interval| {
                let callback = Rc::new(RefCell::new(Some(interval.run)));

                retained.push(callback.clone());
                LocalInterval {
                    every: interval.every,
                    callback: Rc::downgrade(&callback),
                }
            })
            .collect();

        Self {
            scheduled,
            retained,
        }
    }
}
