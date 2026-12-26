use super::*;
use core::ops::AsyncFnMut;

pub async fn run<S, F>(callback: &Cell<Option<F>>, state: &mut S)
where
    F: for<'a> AsyncFnMut(&'a mut S),
{
    let mut running = Running {
        callback,
        work: callback.take(),
    };

    if let Some(work) = &mut running.work {
        work(state).await;
    }
}

struct Running<'a, F> {
    callback: &'a Cell<Option<F>>,
    work: Option<F>,
}
impl<F> Drop for Running<'_, F> {
    fn drop(&mut self) {
        self.callback.set(self.work.take());
    }
}

#[cfg(aktor_cross_core)]
pub(crate) use embassy::new;

#[cfg(aktor_cross_core)]
mod embassy {
    use super::*;
    use crate::{
        local::{clock::AktorGroupClock, hooks::Interval},
        message::consumed,
    };
    use core::{pin::Pin, task::Context, time::Duration};
    use embassy_time::{Instant, Timer};

    pub fn new<S: 'static, F>(every: Duration, run: F) -> Rc<dyn Interval>
    where
        F: for<'a> AsyncFnMut(&'a mut S) + 'static,
    {
        Rc::new(Tick::<S, _> {
            every,
            deadline: Cell::new(Instant::from_ticks(0)),
            work: Cell::new(Some(run)),
            state: PhantomData,
        })
    }

    struct Tick<S, F> {
        every: Duration,
        deadline: Cell<Instant>,
        work: Cell<Option<F>>,
        state: PhantomData<fn(S)>,
    }
    impl<S: 'static, F> Interval for Tick<S, F>
    where
        F: for<'a> AsyncFnMut(&'a mut S) + 'static,
    {
        fn arm(&self) {
            self.deadline.set(clock::Embassy::deadline(self.every));
        }

        fn due(&self, cx: &mut Context<'_>) -> bool {
            // Embassy always yields once, even if the actor spent the whole interval in another call.
            let deadline = self.deadline.get();
            deadline <= Instant::now() || Pin::new(&mut Timer::at(deadline)).poll(cx).is_ready()
        }
    }
    impl<S: 'static, F> Job for Tick<S, F>
    where
        F: for<'a> AsyncFnMut(&'a mut S) + 'static,
    {
        fn run<'s>(
            &'s self,
            state: &'s mut dyn Any,
            hooks: &'s mut hooks::CallHooks<dyn Any>,
            operation: AktorOperation,
        ) -> LocalFuture<'s, ()> {
            Box::pin(async move {
                hooks.before(state, operation);
                let typed = state.downcast_mut::<S>().unwrap_or_else(|| consumed());
                run(&self.work, typed).await;
                hooks.after(state, operation);
            })
        }

        fn close(&self) {
            self.arm();
        }
    }
}
