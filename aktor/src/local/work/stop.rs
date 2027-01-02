use super::*;

#[cfg(feature = "std")]
pub(super) type Signal = alloc::sync::Arc<crate::stopping::LocalStop>;

#[cfg(not(feature = "std"))]
pub(super) type Signal = Rc<Flag>;

#[cfg(not(feature = "std"))]
#[derive(Default)]
pub(super) struct Flag {
    stopped: Cell<bool>,
    changed: Event,
    callbacks: RefCell<Vec<alloc::rc::Weak<Callback>>>,
}

#[cfg(not(feature = "std"))]
type Callback = Cell<Option<Box<dyn FnOnce()>>>;

#[cfg(not(feature = "std"))]
#[derive(Clone)]
pub struct AktorStopping(Signal);

#[cfg(not(feature = "std"))]
#[must_use]
pub struct AktorStopGuard {
    _callback: Rc<Callback>,
}

#[cfg(not(feature = "std"))]
impl AktorStopping {
    pub fn is_stopping(&self) -> bool {
        self.0.stopped.get()
    }

    pub async fn stopped(&self) {
        let changed = self.0.changed.listen();
        poll_fn(|cx| {
            changed.register(cx);
            if self.is_stopping() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    pub fn on_stop(&self, callback: impl FnOnce() + 'static) -> AktorStopGuard {
        let run = Rc::new(Callback::default());
        if self.is_stopping() {
            callback();
        } else {
            run.set(Some(Box::new(callback)));
            let mut callbacks = self.0.callbacks.borrow_mut();
            callbacks.retain(|entry| entry.strong_count() > 0);
            callbacks.push(Rc::downgrade(&run));
        }

        AktorStopGuard { _callback: run }
    }
}

#[cfg(not(feature = "std"))]
shows! {
    [] AktorStopping (stop => stopping: stop.is_stopping());
    [] AktorStopGuard;
}

impl State {
    pub fn token(&self) -> AktorStopping {
        #[cfg(feature = "std")]
        return AktorStopping::local(self.stop.clone());
        #[cfg(not(feature = "std"))]
        AktorStopping(self.stop.clone())
    }

    pub fn request_stop(&self) {
        if self.stopping.get().is_some() {
            return;
        }

        self.stopping.get_or_init(clock::now);
        if !self.done.get()
            && self.rules.at_stop == AktorAtStop::MustFinish
            && !self.owner.is_stopping()
        {
            *self.deadline.borrow_mut() = self.owner.grace().map(self.timer);
        }

        #[cfg(feature = "std")]
        if let Some(waiting) = self.stop.flag.close() {
            while let Some(callback) = self.stop.flag.next_callback() {
                contain(callback, |error| self.panic(AktorAt::OnStop, error));
            }
            crate::waker::wake_all(waiting, crate::waker::report_waker_panic);
        }
        #[cfg(not(feature = "std"))]
        {
            self.stop.stopped.set(true);

            // The first callback can drop the guard for the next one.
            let callbacks: Vec<_> = self
                .stop
                .callbacks
                .take()
                .into_iter()
                .filter_map(|entry| entry.upgrade()?.take())
                .collect();
            for run in callbacks {
                run();
            }

            self.stop.changed.notify(crate::waker::report_waker_panic);
        }
        self.owner.wake();
    }

    pub fn expired(&self, cx: &mut Context<'_>) -> bool {
        let Some(mut timer) = self.deadline.take() else {
            return false;
        };

        if timer.as_mut().poll(cx).is_ready() {
            return true;
        }

        *self.deadline.borrow_mut() = Some(timer);
        false
    }
}

#[cfg(not(feature = "std"))]
pub(crate) use super::super::turn::{poll_cut, stopping};

#[cfg(feature = "std")]
std::thread_local! {
    static STOP: Cell<Option<bool>> = const { Cell::new(None) };
    static OBSERVED: Cell<bool> = const { Cell::new(false) };
}

#[cfg(feature = "std")]
pub fn enter<T>(stopping: bool, cut: bool, poll: impl FnOnce() -> T) -> T {
    struct Restore(Option<bool>, bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            STOP.set(self.0);
            OBSERVED.set(self.1);
        }
    }

    let _restore = Restore(
        STOP.replace(stopping.then_some(cut)),
        OBSERVED.replace(false),
    );
    poll()
}

#[cfg(feature = "std")]
pub(crate) fn stopping(_: &Context<'_>) -> bool {
    STOP.get().is_some()
}

#[cfg(feature = "std")]
pub(crate) fn poll_cut(_: &Context<'_>, waited: bool) -> Option<Poll<()>> {
    (STOP.get() == Some(true)).then(|| {
        if OBSERVED.replace(true) && !waited {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
}
