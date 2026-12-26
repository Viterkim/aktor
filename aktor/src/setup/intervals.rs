use super::*;
#[cfg(aktor_cross_core)]
use crate::local::hooks;
use crate::{
    local::{AktorLocal, AktorLocalRequest, interval},
    message::LocalFuture,
    operation::AktorOperation,
};
use alloc::rc::{Rc, Weak};
use core::{any::Any, cell::Cell, ops::AsyncFnMut};

pub type Sleep = fn(Duration) -> LocalFuture<'static, ()>;
pub type Timer<S> = Box<dyn FnOnce(&AktorLocal<S>) -> LocalFuture<'static, ()>>;

#[derive(Clone, Copy, Debug)]
pub enum RunsOn {
    Owner(Sleep),
    #[cfg(any(aktor_task, aktor_browser_local))]
    Runtime(Sleep),
}

// On the closure and not in the launch, so an actor without intervals doesn't compile the timer.
pub trait AktorLocalInterval<S> {
    fn timer(self: Box<Self>, every: Duration, on: RunsOn) -> (Rc<dyn Any>, Timer<S>);

    #[cfg(aktor_cross_core)]
    fn on_owner(self: Box<Self>, every: Duration) -> Rc<dyn hooks::Interval>;
}
impl<S: 'static, F> AktorLocalInterval<S> for F
where
    F: for<'a> AsyncFnMut(&'a mut S) + 'static,
{
    fn timer(self: Box<Self>, every: Duration, on: RunsOn) -> (Rc<dyn Any>, Timer<S>) {
        let callback = Rc::new(Cell::new(Some(*self)));
        let interval = Interval {
            every,
            callback: Rc::downgrade(&callback),
        };

        let timer: Timer<S> = Box::new(move |handle| match on {
            RunsOn::Owner(sleep) => Box::pin(interval.on_owner(handle.clone(), sleep)),
            #[cfg(any(aktor_task, aktor_browser_local))]
            RunsOn::Runtime(sleep) => Box::pin(interval.on_runtime(handle.downgrade(), sleep)),
        });
        (callback, timer)
    }

    #[cfg(aktor_cross_core)]
    fn on_owner(self: Box<Self>, every: Duration) -> Rc<dyn hooks::Interval> {
        interval::new::<S, _>(every, *self)
    }
}

pub fn timers<S: 'static, Kind: AktorMode<Interval<S> = dyn AktorLocalInterval<S>>>(
    intervals: Vec<AktorInterval<S, Kind>>,
    on: RunsOn,
) -> (Vec<Rc<dyn Any>>, Vec<Timer<S>>) {
    let mut callbacks = Vec::new();
    let mut timers = Vec::new();

    for interval in intervals {
        let (callback, timer) = interval.run.timer(interval.every, on);
        callbacks.push(callback);
        timers.push(timer);
    }

    (callbacks, timers)
}

struct Interval<F> {
    every: Duration,
    callback: Weak<Cell<Option<F>>>,
}
impl<F: 'static> Interval<F> {
    async fn on_owner<S: 'static>(self, handle: AktorLocal<S>, sleep: Sleep)
    where
        F: for<'a> AsyncFnMut(&'a mut S),
    {
        if !handle.observe_ready().await {
            return;
        }

        loop {
            sleep(self.every).await;

            if !self.tick(&handle).await {
                break;
            }
        }
    }

    #[cfg(any(aktor_task, aktor_browser_local))]
    async fn on_runtime<S: 'static>(self, handle: crate::local::WeakHandle<S>, sleep: Sleep)
    where
        F: for<'a> AsyncFnMut(&'a mut S),
    {
        let Some(starting) = handle.upgrade() else {
            return;
        };
        tokio::select! {
            biased;
            _ = handle.wait_closing() => return,
            ready = starting.observe_ready() => if !ready { return },
        }
        drop(starting);

        loop {
            tokio::select! {
                biased;
                _ = handle.wait_closing() => break,
                _ = sleep(self.every) => {},
            }

            let Some(strong) = handle.upgrade() else {
                break;
            };

            tokio::select! {
                biased;
                _ = handle.wait_closing() => break,
                admitted = self.tick(&strong) => {
                    if !admitted { break; }
                },
            }
        }
    }

    async fn tick<S: 'static>(&self, handle: &AktorLocal<S>) -> bool
    where
        F: for<'a> AsyncFnMut(&'a mut S),
    {
        let callback = self.callback.clone();
        let request = AktorLocalRequest::new(
            handle,
            AktorOperation::INTERVAL,
            async move |state: &mut S, ()| {
                let Some(callback) = callback.upgrade() else {
                    return;
                };

                interval::run(&callback, state).await;
            },
            (),
        );

        request.run_interval().await
    }
}
