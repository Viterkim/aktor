use super::*;
use crate::report::{Judged, Looked, PushWatch, Stuck};
#[cfg(feature = "std")]
use crate::{
    panic::{dispose_with, panics_in},
    report::report_late_panic,
};
use core::{
    future::{Future, poll_fn},
    task::{Context, Poll},
};

/// On a board the `critical-section` implementation has to lock out every core that calls.
pub(crate) fn channel<S>(
    capacity: usize,
    actor: Option<(&crate::embassy::AktorGroup, &str)>,
) -> (AktorCrossCore<S, (), ()>, Inbox) {
    let embassy = actor.map(|(group, name)| EmbassyCalls {
        name: name.into(),
        on_failure: group.on_failure(),
        warned: Default::default(),
    });

    let inner = Arc::new(Inner {
        queue: lock::new(Queue {
            owner: Theirs::default(),
            idle: false,
            open: true,
            // The group keeps the actor open even if the user drops their last handle.
            handles: 1 + usize::from(actor.is_some()),
            grace: actor.map(|(group, _)| group.killswitch().grace()),
            stuck: None,
            calls: Calls::new(capacity),
        }),
        completed: AtomicBool::new(false),
        polling: AtomicBool::new(false),
        status: Arc::new(Status {
            state: lock::new(Progress {
                embassy,
                ..Progress::default()
            }),
            changed: Arc::new(Event::default()),
        }),
    });

    (
        AktorCrossCore {
            membership: (),
            inner: inner.clone(),
            role: PhantomData,
        },
        inner,
    )
}

impl Queue {
    pub fn wake_idle(&mut self) -> Theirs {
        if self.idle {
            self.owner.take()
        } else {
            Theirs::default()
        }
    }

    fn close(&mut self) -> Theirs {
        self.open = false;
        self.owner.take()
    }
}

impl Inner {
    pub fn has_work(&self) -> bool {
        lock::with(&self.queue, |queue| !queue.calls.is_empty())
    }

    pub fn poll<T: Copy>(&self, interval: Option<T>) -> Poll<Received<T>> {
        let next = lock::with(&self.queue, |queue| {
            if queue.stuck.is_some() {
                return Poll::Pending;
            }

            queue.calls.watch.refresh(&self.completed);
            if let Some(tick) = interval
                && queue.open
                && queue.calls.take_interval_turn()
            {
                queue.calls.watch.running = Some(AktorOperation::INTERVAL);
                return Poll::Ready(Received::Interval(tick));
            }

            let message = queue.calls.pop_front();
            queue.calls.watch.running = message.as_ref().map(|call| call.operation);
            match message {
                Some(message) => Poll::Ready(Received::Call(message)),
                None if !queue.open => Poll::Ready(Received::Closed),
                None => {
                    queue.idle = true;
                    Poll::Pending
                }
            }
        });

        #[cfg(all(test, feature = "std"))]
        if next.is_pending()
            && let Some(action) = tests::EMPTY_QUEUE.with(|action| action.borrow_mut().take())
        {
            action();
        }

        next
    }

    pub fn begin_poll(&self, cx: &Context<'_>) -> (bool, Option<Stuck>) {
        // Only a close or a pile of pushes needs to wake a busy owner.
        let begin = |queue: &mut Queue| {
            self.polling.store(true, Ordering::Release);
            queue.idle = false;
            queue.calls.watch.refresh(&self.completed);
            (queue.calls.watch.turns(), queue.stuck)
        };
        if let Some(result) = lock::with(&self.queue, |queue| {
            (!queue.open || queue.owner.is(cx.waker())).then(|| begin(queue))
        }) {
            return result;
        }

        let mut wake = Theirs::of(cx);
        let result = lock::with(&self.queue, |queue| {
            if queue.open {
                core::mem::swap(&mut queue.owner, &mut wake);
            }
            begin(queue)
        });
        wake.drop_with(|payload| self.status.caught(payload));
        result
    }

    pub fn end_poll(&self) {
        self.polling.store(false, Ordering::Release);
    }

    pub fn watch<T>(&self, action: impl FnOnce(&mut PushWatch) -> T) -> T {
        lock::with(&self.queue, |queue| {
            queue.calls.watch.refresh(&self.completed);
            action(&mut queue.calls.watch)
        })
    }

    pub fn finished(&self) {
        self.completed.store(true, Ordering::Release);
    }

    pub fn lost(&self) {
        lock::with(&self.status.state, |state| state.lost = true);
    }

    pub fn take_calls(&self) -> Calls<Message> {
        lock::with(&self.queue, |queue| queue.calls.take())
    }

    pub fn take_lost_inputs(&self) -> Vec<AktorOperation> {
        lock::with(&self.status.state, |state| {
            core::mem::take(&mut state.lost_inputs)
        })
    }

    pub fn complete(
        &self,
        result: Result<(), OwnerFailure>,
        stopped: bool,
        mut diagnostics: Vec<OwnerFailure>,
    ) -> (Vec<AktorOperation>, Vec<OwnerFailure>) {
        let status = &self.status;
        let reports = lock::with(&status.state, |state| {
            state.stopped = stopped || result.is_err();

            let drops = core::mem::take(&mut state.diagnostics);
            let mut saved = drops.iter().cloned();
            state.completed = Some(result.and_then(|()| saved.next().map_or(Ok(()), Err)));
            diagnostics.extend(saved);
            state.diagnostics = diagnostics;

            (core::mem::take(&mut state.lost_inputs), drops)
        });

        status.wake();
        reports
    }

    pub fn close(&self) {
        let owner = lock::with(&self.queue, |queue| queue.open.then(|| queue.close()));
        if let Some(owner) = owner {
            self.status.closing(owner);
        }
    }

    pub fn commit_push(&self, message: Message) -> Result<Theirs, Message> {
        let (wake, done) = lock::with(&self.queue, |queue| {
            if !queue.open {
                return Err(message);
            }

            let piled_up = queue.calls.push(message).is_some();
            let done = piled_up.then(|| queue.calls.watch.done(&self.completed));
            Ok((queue.wake_idle(), done))
        })?;

        if let Some(done) = done {
            self.check_pressure(done);
        }
        Ok(wake)
    }

    #[cold]
    fn check_pressure(&self, done: u32) {
        let looked = Looked::now(done);

        let wake = lock::with(&self.queue, |queue| {
            if !queue.open {
                return None;
            }
            let waiting = queue.calls.piled_up()?;
            let grace = queue.grace?;
            let is_polling = self.polling.load(Ordering::Acquire);
            let watch = &mut queue.calls.watch;
            // A call finished while this push slept, so `looked.now` is too old to count from.
            if watch.done(&self.completed) != looked.done {
                return None;
            }

            match watch.pushed(waiting, grace, &looked.now, is_polling) {
                Judged::Fine => None,
                Judged::Ask => Some(queue.owner.take()),
                Judged::Stuck(stuck) => {
                    queue.stuck = Some(stuck);
                    Some(queue.close())
                }
            }
        });

        if let Some(wake) = wake {
            self.status.wake_one(wake);
        }
    }
}

impl Status {
    pub fn lost_input(&self, operation: AktorOperation, stopped: bool) -> bool {
        lock::with(&self.state, |state| {
            if state.completed.is_some() || !stopped && !state.lost {
                return false;
            }

            state.lost_inputs.push(operation);
            true
        })
    }

    pub fn owner_is_gone(&self) -> bool {
        lock::with(&self.state, |state| state.completed.is_some())
    }

    fn wake(&self) {
        self.changed.notify(|payload| self.caught(payload));
    }

    fn closing(&self, owner: Theirs) {
        self.wake_one(owner);
        self.wake();
    }

    #[cold]
    fn caught(&self, payload: Payload) {
        #[cfg(feature = "std")]
        {
            self.secondary(&payload);
            dispose_with(payload, |nested| self.secondary(nested));
        }
        #[cfg(not(feature = "std"))]
        let () = payload;
    }

    pub fn wake_one(&self, waker: Theirs) {
        waker.wake(|payload| self.caught(payload));
    }

    #[cfg(feature = "std")]
    pub fn secondary(&self, payload: &Box<dyn Any + Send>) {
        let report = er_new!(crate::local::OwnerError::Runner, panics_in(payload)).into();
        let late = lock::with(&self.state, |state| {
            if state.completed.is_some() {
                return true;
            }

            state.diagnostics.push(report);
            false
        });

        if late {
            report_late_panic(None, crate::AktorPhase::Drop, payload);
        }
    }
}

impl<S, Role, Member> AktorCrossCore<S, Role, Member> {
    pub(crate) fn with_membership<T, R, M>(&self, membership: M) -> AktorCrossCore<T, R, M> {
        lock::with(&self.inner.queue, |queue| queue.handles += 1);
        AktorCrossCore {
            inner: self.inner.clone(),
            membership,
            role: PhantomData,
        }
    }

    fn name(&self) -> String {
        lock::with(&self.inner.status.state, |state| {
            let calls = state.embassy.as_ref();
            calls.map(|calls| calls.name.clone()).unwrap_or_default()
        })
    }
}
impl<S, Role, Member: Copy> AktorCrossCore<S, Role, Member> {
    pub(crate) fn bind_role<R>(self) -> AktorCrossCore<S, R, Member> {
        self.with_membership(self.membership)
    }

    #[doc(hidden)]
    pub fn downgrade(&self) -> WeakHandle<S, Role, Member> {
        WeakHandle {
            inner: Arc::downgrade(&self.inner),
            membership: self.membership,
            role: PhantomData,
        }
    }

    #[doc(hidden)]
    pub fn completion(&self) -> Completion {
        Completion {
            status: self.inner.status.clone(),
        }
    }
}
impl<S, Role> AktorCrossCore<S, Role> {
    pub(crate) fn actor_id(&self) -> crate::ActorId {
        self.membership
    }
}
impl<S, Role> AktorCrossCore<S, Role, ()> {
    pub fn shutdown(&self) -> Completion {
        self.inner.close();
        self.completion()
    }
}
impl<S, Role, Member: Copy> Clone for AktorCrossCore<S, Role, Member> {
    fn clone(&self) -> Self {
        self.with_membership(self.membership)
    }
}
impl<S, Role, Member> Drop for AktorCrossCore<S, Role, Member> {
    fn drop(&mut self) {
        let wake = lock::with(&self.inner.queue, |queue| {
            queue.handles -= 1;
            (queue.handles == 0).then(|| queue.close())
        });

        if let Some(wake) = wake {
            self.inner.status.closing(wake);
        }
    }
}

impl<S, Role, Member: Copy> WeakHandle<S, Role, Member> {
    pub fn upgrade(&self) -> Option<AktorCrossCore<S, Role, Member>> {
        let inner = self.inner.upgrade()?;
        let open = lock::with(&inner.queue, |queue| {
            if !queue.open {
                return false;
            }

            queue.handles += 1;
            true
        });

        if open {
            Some(AktorCrossCore {
                inner,
                membership: self.membership,
                role: PhantomData,
            })
        } else {
            None
        }
    }
}
impl<S, Role, Member: Copy> Clone for WeakHandle<S, Role, Member> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }
}

impl Completion {
    async fn observe(self) -> Result<(), (OwnerError, String)> {
        let changed = Event::listen(&self.status.changed);

        let result = poll_fn(|cx| {
            changed.register(cx);
            lock::with(&self.status.state, |state| state.completed.clone())
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await;

        let Err(report) = result else {
            return Ok(());
        };

        let secondary = lock::with(&self.status.state, |state| state.diagnostics.clone());
        let kind = OwnerError::Completion;
        #[cfg(target_has_atomic = "ptr")]
        let tree = kind.er_add(report).er_add(secondary);
        #[cfg(not(target_has_atomic = "ptr"))]
        let tree = secondary.into_iter().fold(
            kind.er_save("the first failure", report.er_snapshot()),
            |tree, error| tree.er_save("a later one", error.er_snapshot()),
        );

        Err(tree.er_split())
    }
}
impl core::future::IntoFuture for Completion {
    type Output = Result<(), (OwnerError, String)>;
    type IntoFuture = core::pin::Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.observe())
    }
}

shows! {
    [S, Role, Member] AktorCrossCore<S, Role, Member> (actor => name: actor.name());
    [S, Role, Member] WeakHandle<S, Role, Member>;
    [] Completion;
}
