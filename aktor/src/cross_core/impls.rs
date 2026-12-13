use super::*;
use crate::report::SHUTDOWN_CUT;
use crate::{AktorExecution, AktorFailureInput, AktorPhase, FailureId};
#[cfg(feature = "std")]
use crate::{
    local::panic,
    panic::{dispose_with, panic_tree},
    report::report_late_panic,
};
use core::{
    cell::Cell,
    future::{Future, poll_fn},
    task::Poll,
};
#[cfg(test)]
use er::*;

#[cfg(any(feature = "embassy_cross_core", test))]
/// The target's critical-section implementation must synchronize every calling core.
pub(crate) fn channel<S>(
    capacity: usize,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> crate::message::AktorStateResult<(AktorCrossCore<S, (), ()>, Owner<S>)> {
    if capacity == 0 {
        return Err(crate::message::AktorStateError::ZeroCapacity);
    }

    let (handle, inner) = build(
        capacity,
        (),
        #[cfg(aktor_host_producer)]
        producer,
    );
    Ok((handle, Owner::new(inner)))
}

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_feature = "atomics"
))]
pub(crate) fn browser_channel<S>(
    capacity: usize,
    id: crate::ActorId,
) -> (AktorCrossCore<S>, impl FnOnce() -> Owner<S> + Send) {
    let (handle, inner) = build(
        capacity,
        id,
        #[cfg(aktor_host_producer)]
        producer,
    );
    (handle, move || Owner::new(inner))
}

pub(crate) fn closed_channel<S>(
    id: crate::ActorId,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> (AktorCrossCore<S>, Owner<S>) {
    let (handle, inner) = build(
        1,
        id,
        #[cfg(aktor_host_producer)]
        producer,
    );
    (handle, Owner::new(inner))
}

fn build<S, Member>(
    capacity: usize,
    membership: Member,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> (AktorCrossCore<S, (), Member>, Arc<Inner<S>>) {
    let inner = Arc::new(Inner {
        #[cfg(aktor_host_producer)]
        producer,
        queue: Mutex::new(RefCell::new(Queue {
            owner: None,
            open: true,
            cancelled: false,
            handles: 1,
            grace: None,
            stuck: None,
            #[cfg(all(
                feature = "wasm_threads",
                target_family = "wasm",
                target_feature = "atomics"
            ))]
            thread: None,
            ordinary: Calls::new(capacity),
            services: Default::default(),
        })),
        completed: AtomicBool::new(false),
        space: Arc::new(Event::default()),
        status: Arc::new(Status {
            state: Mutex::new(RefCell::new(State {
                returned: Vec::new(),
                lost: None,
                refused: None,
                cut_call: false,
                ran_out: false,
                init: crate::InitState::NeverEntered,
                cleanup_completed: false,
                group_stopped: false,
                closing: false,
                finishing: false,
                ready: None,
                completed: None,
                diagnostics: Vec::new(),
                #[cfg(feature = "std")]
                pending_drops: None,
                #[cfg(feature = "std")]
                saved: None,
                #[cfg(feature = "std")]
                phase: None,
                cleanup_failure: None,
            })),
            changed: Arc::new(Event::default()),
        }),
    });

    (
        AktorCrossCore {
            membership,
            inner: inner.clone(),
            role: PhantomData,
        },
        inner,
    )
}

impl<S> Owner<S> {
    fn new(inner: Arc<Inner<S>>) -> Self {
        Self {
            inner,
            hooks: CallHooks::NONE,
            supervisor: None,
            local: PhantomData,
            intervals: Vec::new(),
            interval_cursor: 0,
            work_cursor: 0,
            armed: true,
        }
    }
}

impl<S> Inner<S> {
    pub fn close(&self) {
        let was_open = self.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();
            let was_open = queue.open;

            self.close_queue(&mut queue);
            was_open
        });

        // Only the first close notifies, so a second one can't retrigger a panicking waker.
        if was_open {
            self.notify();
        }
    }

    pub fn cancel_calls(&self) {
        self.queue.lock(|queue| queue.borrow_mut().cancelled = true);
        self.notify();
    }

    fn is_cancelled(&self) -> bool {
        self.queue.lock(|queue| queue.borrow().cancelled)
    }

    fn mark_cut(&self) {
        self.status
            .state
            .lock(|state| state.borrow_mut().cut_call = true);
    }

    fn notify(&self) {
        // Move the owner waker inside the catch, since dropping it can panic too.
        let owner = Cell::new(self.queue.lock(|queue| queue.borrow_mut().owner.take()));
        let owner = || {
            if let Some(owner) = owner.take() {
                owner.wake();
            }
        };
        let space = || self.status.wake(&self.space);
        let changed = || self.status.wake(&self.status.changed);
        let wakes: [&dyn Fn(); 3] = [&owner, &space, &changed];

        #[cfg(feature = "std")]
        panic::run_each(
            wakes,
            |wake| wake(),
            |payload| self.status.secondary(payload),
        );
        #[cfg(not(feature = "std"))]
        for wake in wakes {
            wake();
        }
    }

    fn close_queue(&self, queue: &mut Queue<S>) {
        if queue.open {
            queue.open = false;
            self.status.state.lock(|state| {
                let mut state = state.borrow_mut();
                state.refused = state.lost.clone();
                state.closing = true;
            });
        }
    }

    fn discard_queued(&self) {
        self.close();
        let discarded = self.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();

            self.status
                .state
                .lock(|state| state.borrow_mut().finishing = true);
            (queue.ordinary.take(), core::mem::take(&mut queue.services))
        });

        let (ordinary, services) = discarded;
        #[cfg(feature = "std")]
        let primary = panic::discard(ordinary.chain(services), |payload| {
            self.status.secondary(payload)
        });
        #[cfg(not(feature = "std"))]
        for message in ordinary.chain(services) {
            drop(message);
        }
        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            std::panic::resume_unwind(payload);
        }
    }

    pub fn teardown(&self, result: Result<(), OwnerFailure>, delivery: Option<crate::Delivery>) {
        self.status
            .state
            .lock(|state| state.borrow_mut().returned.extend(delivery));
        // A panicking waker in close still has to leave the queue dropped and completion published.
        #[cfg(feature = "std")]
        let mut primary =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.close())).err();
        #[cfg(not(feature = "std"))]
        self.close();

        let mut completion = CompletionGuard {
            status: self.status.clone(),
            fallback: result.as_ref().err().cloned(),
            armed: true,
        };

        #[cfg(feature = "std")]
        if let Err(payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.discard_queued()))
        {
            match primary {
                Some(_) => {
                    self.status.secondary(&payload);
                    dispose_with(payload, |nested| self.status.secondary(nested));
                }
                None => primary = Some(payload),
            }
        }
        #[cfg(not(feature = "std"))]
        self.discard_queued();

        #[cfg(feature = "std")]
        let result = if result.is_ok() && primary.is_some() {
            Err(completion.fallback.clone().unwrap_or_else(work_destroyed))
        } else {
            result
        };

        #[cfg(feature = "std")]
        if let Some(payload) = &primary {
            let error = er_new!(RunErr::new(None), panic_tree(payload)).into();
            self.status
                .state
                .lock(|state| state.borrow_mut().diagnostics.push(error));
        }
        // Disarm before waking waiters, a panicking waiter waker is the waiter's problem.
        let failed = result.is_err();
        if let Err(error) = result {
            self.status.publish(Err(error));
        }
        completion.armed = false;

        if failed {
            self.status.wake_published();
        }

        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            std::panic::resume_unwind(payload);
        }
    }

    pub fn commit_push(&self, message: Message<S>) -> Result<Option<Waker>, Message<S>> {
        let (wake, stuck) = self.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();
            if !queue.open {
                return Err(message);
            }

            if let Some(waiting) = queue.ordinary.push(message)
                && let Some(grace) = queue.grace
                && let Some(stuck) =
                    queue
                        .ordinary
                        .watch
                        .pushed_shared(waiting, grace, &self.completed)
            {
                queue.stuck = Some(stuck);
                self.close_queue(&mut queue);
                return Ok((None, true));
            }

            Ok((queue.owner.take(), false))
        })?;

        if stuck {
            #[cfg(all(
                feature = "wasm_threads",
                target_family = "wasm",
                target_feature = "atomics"
            ))]
            self.stop_thread();
            self.notify();
        }
        Ok(wake)
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    fn stop_thread(&self) {
        let thread = self.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();
            queue.thread.take().zip(queue.stuck)
        });
        if let Some(((name, kill), stuck)) = thread {
            let source = crate::AktorFailureSource::actor(
                (),
                name,
                AktorExecution::BrowserThread,
                AktorPhase::Runner,
            );
            let failure = AktorFailureInput::from_tree(er_new!(source, stuck));
            let delivery = kill.record_failure(failure, false, |_| {});
            self.status.state.lock(|state| {
                let mut state = state.borrow_mut();
                state.lost = Some(delivery.clone());
                state.returned.push(delivery);
            });
        }
    }

    pub fn commit_service(&self, message: Message<S>) -> Result<Option<Waker>, Message<S>> {
        self.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();

            // A latest session can still run its last input while the mailbox closes.
            if self.status.state.lock(|state| state.borrow().finishing) {
                return Err(message);
            }

            queue.services.push_back(message);
            Ok(queue.owner.take())
        })
    }
}

impl Supervisor {
    fn fail(&self, phase: AktorPhase, report: OwnerFailure) -> FailureId {
        let startup = phase == AktorPhase::Start;
        let source = crate::AktorFailureSource::Actor {
            id: (),
            name: self.name.clone(),
            kind: self.kind,
            phase,
        };
        let failure = AktorFailureInput {
            source,
            cause: crate::types::Recorded::CrossCore(report),
        };
        self.kill.record(failure, startup).0
    }
}

impl Status {
    pub fn wake(&self, event: &Event) {
        #[cfg(feature = "std")]
        event.notify(|payload| self.secondary(payload));
        #[cfg(not(feature = "std"))]
        event.notify();
    }

    pub fn wake_published(&self) {
        #[cfg(feature = "std")]
        if let Err(payload) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.wake(&self.changed)))
        {
            self.secondary(&payload);
            dispose_with(payload, |nested| self.secondary(nested));
        }
        #[cfg(not(feature = "std"))]
        self.wake(&self.changed);
    }

    fn readiness(&self) -> Option<Result<(), OwnerFailure>> {
        self.state.lock(|state| {
            let state = state.borrow();

            state.ready.clone().or_else(|| {
                state.completed.as_ref().map(|completed| match completed {
                    Ok(()) => Err(stopped_during_start()),
                    Err(error) => Err(error.clone()),
                })
            })
        })
    }

    pub fn wake_one(&self, waker: Waker) {
        #[cfg(feature = "std")]
        panic::wake_each([waker], |payload| self.secondary(payload));
        #[cfg(not(feature = "std"))]
        waker.wake();
    }

    #[cfg(feature = "std")]
    pub fn secondary(&self, payload: &Box<dyn std::any::Any + Send>) {
        let report = er_new!(RunErr::new(None), panic_tree(payload)).into();
        let late = self.state.lock(|state| {
            let mut state = state.borrow_mut();
            if let Some(Ok(())) = &state.completed {
                return true;
            }

            if let Some(pending) = &mut state.pending_drops {
                pending.push(report);
            } else if state.completed.is_none() && state.saved.is_none() {
                state.saved = Some(report);
            } else {
                state.diagnostics.push(report);
            }
            false
        });

        if late {
            report_late_panic(None, AktorPhase::Drop, payload);
        }
    }

    pub fn finish(&self, result: Result<(), OwnerFailure>) {
        self.publish(result);
        self.wake(&self.changed);
    }

    fn publish(&self, result: Result<(), OwnerFailure>) {
        self.state.lock(|state| {
            let mut state = state.borrow_mut();
            let state = &mut *state;

            #[cfg(feature = "std")]
            let result = match (result, state.saved.take()) {
                (Ok(()), Some(saved)) => Err(saved),
                (Err(error), Some(saved)) => {
                    state.diagnostics.push(saved);
                    Err(error)
                }
                (result, None) => result,
            };

            match (&state.completed, result) {
                (None, result) => state.completed = Some(result),
                (Some(Err(primary)), Err(error)) => {
                    if !OwnerFailure::ptr_eq(primary, &error) {
                        state.diagnostics.push(error);
                    }
                }
                (Some(Ok(())), Err(error)) => state.diagnostics.push(error),
                (Some(_), Ok(())) => {}
            }
        });
    }
}

#[cfg(feature = "embassy_cross_core")]
impl<Clock: crate::local::clock::AktorGroupClock>
    crate::start_context::AktorStartContext<crate::local::AktorGroup<Clock>>
{
    pub fn cross_core_member<S>(&self, handle: AktorCrossCore<S, (), ()>) -> AktorCrossCore<S> {
        handle.with_membership(self.group.killswitch().actor_id())
    }
}

impl<S> Clone for Control<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}
impl<S> Control<S> {
    pub(crate) fn shutdown(&self) {
        self.inner.close();
    }

    pub(crate) fn cancel_calls(&self) {
        self.inner.cancel_calls();
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_os = "unknown",
        target_feature = "atomics"
    ))]
    pub(crate) fn completion(&self) -> Completion {
        Completion {
            status: self.inner.status.clone(),
        }
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_os = "unknown",
        target_feature = "atomics"
    ))]
    pub(crate) fn finish_failed(&self, failure: ErTree<RunErr>, delivery: crate::Delivery) {
        let failure = failure.into();

        // Teardown panics are already recorded, don't unwind before the page monitor retires.
        #[cfg(feature = "std")]
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.inner.teardown(Err(failure), Some(delivery))
        })) {
            crate::panic::dispose_with(payload, |nested| self.inner.status.secondary(nested));
        }
        #[cfg(not(feature = "std"))]
        self.inner.teardown(Err(failure), Some(delivery));
    }
}

impl<S, Role, Member: Copy> AktorCrossCore<S, Role, Member> {
    pub(crate) fn bind_role<R>(self) -> AktorCrossCore<S, R, Member> {
        self.inner
            .queue
            .lock(|queue| queue.borrow_mut().handles += 1);
        AktorCrossCore {
            inner: self.inner.clone(),
            membership: self.membership,
            role: PhantomData,
        }
    }

    pub fn downgrade(&self) -> WeakHandle<S, Role, Member> {
        WeakHandle {
            inner: Arc::downgrade(&self.inner),
            membership: self.membership,
            role: PhantomData,
        }
    }

    pub(crate) fn control(&self) -> Control<S> {
        Control {
            inner: self.inner.clone(),
        }
    }

    pub fn completion(&self) -> Completion {
        Completion {
            status: self.inner.status.clone(),
        }
    }

    pub(crate) async fn observe_ready(&self) -> ErResult<(), OwnerError> {
        let changed = Event::listen(&self.inner.status.changed);

        let ready = poll_fn(|cx| {
            changed.register(cx);
            self.inner
                .status
                .readiness()
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await;

        match ready {
            Ok(()) => Ok(()),
            Err(report) => Err(self.completion().failure(OwnerError::Setup, report)),
        }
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
        let last = self.inner.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();

            queue.handles -= 1;

            if queue.handles == 0 {
                self.inner.close_queue(&mut queue);
                true
            } else {
                false
            }
        });

        #[cfg(all(test, feature = "std"))]
        if last {
            let action = tests::LAST_HANDLE.with(|action| action.borrow_mut().take());

            if let Some(action) = action {
                action();
            }
        }

        if last {
            self.inner.notify();
        }
    }
}

impl<S, Role, Member: Copy> WeakHandle<S, Role, Member> {
    pub(crate) fn group_stopped(&self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };

        inner.status.state.lock(|state| {
            state.borrow_mut().group_stopped = true;
        });
        inner.status.wake(&inner.status.changed);
    }

    pub fn upgrade(&self) -> Option<AktorCrossCore<S, Role, Member>> {
        let inner = self.inner.upgrade()?;
        let open = inner.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();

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
    pub(crate) fn succeed(&self) {
        self.status.publish(Ok(()));
        self.status.wake_published();
    }

    #[cfg(feature = "embassy_cross_core")]
    pub(crate) fn owner_status(&self) -> crate::local::OwnerStatus {
        self.status.state.lock(|state| {
            let state = state.borrow();

            crate::local::OwnerStatus {
                cleanup: state.cleanup_completed.into(),
                ran_past_grace: state.cut_call || state.ran_out,
                init: state.init,
            }
        })
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn initialized(&self) -> bool {
        self.status.readiness().is_some_and(|ready| ready.is_ok())
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn cleanup_completed(&self) -> bool {
        self.status
            .state
            .lock(|status| status.borrow().cleanup_completed)
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn cut_call(&self) -> bool {
        self.status.state.lock(|status| {
            let status = status.borrow();

            status.cut_call || status.ran_out
        })
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn ran_out(&self) -> bool {
        self.status.state.lock(|status| status.borrow().ran_out)
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn cleanup_failed(&self) -> bool {
        self.status
            .state
            .lock(|state| state.borrow().cleanup_failure.is_some())
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn init(&self) -> crate::InitState {
        self.status.state.lock(|s| s.borrow().init)
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn interrupted_phase(&self) -> AktorPhase {
        self.status.state.lock(|s| {
            s.borrow()
                .phase
                .as_ref()
                .map(Activity::phase)
                .unwrap_or(AktorPhase::Join)
        })
    }

    async fn observe(&self) -> Result<(), (OwnerError, String)> {
        let changed = Event::listen(&self.status.changed);

        let result = poll_fn(|cx| {
            changed.register(cx);
            self.status
                .state
                .lock(|state| state.borrow().completed.clone())
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await;

        if let Err(report) = result {
            let error = self.report(OwnerError::Completion, report);
            return Err(error);
        }

        Ok(())
    }

    fn report(&self, kind: OwnerError, report: OwnerFailure) -> (OwnerError, String) {
        let tree = self.failure(kind, report);
        let text = tree.er_report();
        (tree.top, text)
    }

    fn failure(&self, kind: OwnerError, report: OwnerFailure) -> ErTree<OwnerError> {
        let secondary = self
            .status
            .state
            .lock(|state| state.borrow().diagnostics.clone());
        #[cfg(target_has_atomic = "ptr")]
        let tree = kind.er_add(report).er_add(secondary);
        #[cfg(not(target_has_atomic = "ptr"))]
        let tree = secondary.into_iter().fold(
            kind.er_save("owner", report.er_snapshot()),
            |tree, error| tree.er_save("teardown", error.er_snapshot()),
        );
        tree
    }
}

#[cfg(feature = "std")]
impl Activity {
    fn phase(&self) -> AktorPhase {
        match self {
            Self::Call(operation) => operation.phase(),
            Self::Phase(phase) => phase.clone(),
        }
    }
}

impl Interval {
    fn arm(&mut self) {
        use crate::local::clock::AktorGroupClock;
        #[cfg(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        ))]
        use crate::local::clock::Browser as Clock;
        #[cfg(not(all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )))]
        use crate::local::clock::Embassy as Clock;

        self.ready = false;
        self.timer = Some(Clock::wait(Clock::deadline(self.every)));
    }
}

impl<S> Owner<S> {
    #[cfg(feature = "embassy_cross_core")]
    pub fn set_intervals(
        &mut self,
        intervals: Vec<crate::AktorInterval<S, crate::AktorKind::EmbassyCrossCore>>,
    ) where
        S: 'static,
    {
        for interval in intervals {
            self.add_interval(interval.every, interval.run);
        }
    }

    pub(crate) fn add_interval(
        &mut self,
        every: core::time::Duration,
        callback: alloc::boxed::Box<dyn crate::setup::AktorIntervalLogic<S>>,
    ) {
        let index = self.hooks.intervals.len();
        self.hooks
            .intervals
            .push(Rc::new(RefCell::new(Some(callback))));
        self.intervals.push(Interval {
            every,
            callback: index,
            ready: false,
            timer: None,
        });
    }

    fn poll_intervals(&mut self, cx: &mut core::task::Context<'_>) {
        for interval in &mut self.intervals {
            if let Some(timer) = &mut interval.timer
                && timer.as_mut().poll(cx).is_ready()
            {
                interval.ready = true;
                interval.timer = None;
            }
        }
    }

    fn next_interval(&mut self) -> Option<usize> {
        let count = self.intervals.len();

        for offset in 0..count {
            let index = (self.interval_cursor + offset) % count;

            if self.intervals[index].ready {
                self.interval_cursor = (index + 1) % count;
                return Some(index);
            }
        }

        None
    }

    fn poll_work(&mut self, cx: &mut core::task::Context<'_>) -> Poll<Option<Work<S>>> {
        let has_intervals = !self.intervals.is_empty();
        if has_intervals && self.inner.queue.lock(|queue| queue.borrow().open) {
            self.poll_intervals(cx);
        }

        for offset in 0..3 {
            let class = (self.work_cursor + offset) % 3;
            let work = if class == 2 {
                if has_intervals && self.inner.queue.lock(|queue| queue.borrow().open) {
                    self.next_interval().map(|index| {
                        self.inner.queue.lock(|queue| {
                            let mut queue = queue.borrow_mut();
                            queue.ordinary.watch.refresh(&self.inner.completed);
                            queue.ordinary.watch.running = Some(AktorOperation::INTERVAL);
                        });
                        Work::Interval(index)
                    })
                } else {
                    None
                }
            } else {
                let (message, writable) = self.inner.queue.lock(|queue| {
                    let mut queue = queue.borrow_mut();
                    let next = if class == 0 {
                        queue.ordinary.pop_front()
                    } else {
                        (queue.services.pop_front(), false)
                    };
                    queue.ordinary.watch.refresh(&self.inner.completed);
                    queue.ordinary.watch.running = next.0.as_ref().map(|message| message.operation);
                    next
                });
                if writable {
                    self.inner.status.wake(&self.inner.space);
                }
                message.map(Work::Message)
            };

            #[cfg(all(test, feature = "std"))]
            if class == 0 && work.is_none() {
                let action = tests::EMPTY_QUEUE.with(|action| action.borrow_mut().take());

                if let Some(action) = action {
                    action();
                }
            }

            if let Some(work) = work {
                self.work_cursor = (class + 1) % 3;

                return Poll::Ready(Some(work));
            }
        }

        let mut wake = Some(cx.waker().clone());
        let (open, empty) = self.inner.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();
            let empty = queue.ordinary.is_empty() && queue.services.is_empty();
            if queue.open && empty {
                core::mem::swap(&mut queue.owner, &mut wake);
            }
            (queue.open, empty)
        });
        drop(wake);

        if !open && empty {
            Poll::Ready(None)
        } else {
            if !empty {
                cx.waker().wake_by_ref();
            }

            Poll::Pending
        }
    }

    #[cfg(feature = "embassy_cross_core")]
    pub(crate) fn manage(
        &mut self,
        name: alloc::string::String,
        kill: crate::local::AktorKillSwitch<crate::local::clock::Embassy>,
    ) {
        self.inner
            .queue
            .lock(|queue| queue.borrow_mut().grace = Some(kill.grace()));
        #[cfg(feature = "std")]
        self.inner.status.state.lock(|s| {
            s.borrow_mut().pending_drops = Some(Vec::new());
        });
        self.supervisor = Some(Supervisor {
            name,
            kind: AktorExecution::EmbassyCrossCore,
            kill: kill.into(),
        });
    }

    fn remember(&self, id: Option<FailureId>) {
        if let (Some(supervisor), Some(id)) = (&self.supervisor, id)
            && let Some(delivery) = supervisor.kill.delivery(id)
        {
            self.inner
                .status
                .state
                .lock(|state| state.borrow_mut().returned.push(delivery));
        }
    }

    fn lost(&self, id: Option<FailureId>) {
        self.remember(id);
        self.inner.status.state.lock(|s| {
            let mut state = s.borrow_mut();
            if state.lost.is_none() {
                state.lost = state.returned.iter().find(|d| Some(d.0) == id).cloned();
            }
        });
    }

    fn fail(&self, phase: AktorPhase, diagnostic: OwnerFailure) -> Option<FailureId> {
        if let Some(supervisor) = &self.supervisor {
            return Some(supervisor.fail(phase, diagnostic));
        }

        let id = FailureId::next(
            #[cfg(aktor_host_producer)]
            self.inner.producer,
        );
        let delivery = crate::Delivery::new(id, crate::types::Recorded::CrossCore(diagnostic));
        self.inner
            .status
            .state
            .lock(|state| state.borrow_mut().returned.push(delivery));
        Some(id)
    }

    #[cfg(all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ))]
    pub(crate) fn manage_thread(&mut self, name: String, kill: crate::AktorKillSwitch) {
        self.inner.queue.lock(|queue| {
            let mut queue = queue.borrow_mut();
            queue.grace = Some(kill.grace());
            queue.thread = Some((name.clone(), kill.clone()));
        });
        #[cfg(feature = "std")]
        self.inner.status.state.lock(|s| {
            s.borrow_mut().pending_drops = Some(Vec::new());
        });
        self.supervisor = Some(Supervisor {
            name,
            kind: AktorExecution::BrowserThread,
            kill: crate::local::StopSignal::Native(kill),
        });
    }

    #[cfg(feature = "std")]
    fn diagnostic(&self, phase: AktorPhase, error: OwnerFailure) {
        self.remember(self.fail(phase, error.clone()));
        self.inner
            .status
            .state
            .lock(|state| state.borrow_mut().diagnostics.push(error));
    }

    #[cfg(feature = "std")]
    fn dispose_panic(&self, payload: Box<dyn std::any::Any + Send>) {
        dispose_with(payload, |nested| {
            self.diagnostic(
                AktorPhase::Drop,
                er_new!(RunErr::new(None), panic_tree(nested)).into(),
            )
        });
    }

    #[cfg(feature = "std")]
    fn dispose_hooks(&mut self) -> Option<Box<dyn std::any::Any + Send>> {
        self.inner
            .status
            .state
            .lock(|s| s.borrow_mut().phase = Some(Activity::Phase(AktorPhase::Drop)));
        let hooks = core::mem::replace(&mut self.hooks, crate::local::hooks::CallHooks::NONE);
        let intervals = core::mem::take(&mut self.intervals);
        let report = |payload: &Box<dyn std::any::Any + Send>| {
            self.diagnostic(
                AktorPhase::Drop,
                er_new!(RunErr::new(None), panic_tree(payload)).into(),
            );
        };

        let mut primary = panic::discard_hooks(hooks, report);

        if let Some(payload) = &primary {
            report(payload);
        }

        if let Some(payload) = panic::discard(intervals, report) {
            report(&payload);

            if primary.is_none() {
                primary = Some(payload);
            } else {
                self.dispose_panic(payload);
            }
        }

        primary
    }

    #[cfg(not(feature = "std"))]
    fn dispose_hooks(&mut self) {
        drop(core::mem::replace(
            &mut self.hooks,
            crate::local::hooks::CallHooks::NONE,
        ));
        drop(core::mem::take(&mut self.intervals));
    }

    #[cfg(all(test, feature = "std"))]
    pub(crate) async fn run_with<Start, StartFuture, End, EndFuture>(
        self,
        start: Start,
        end: End,
    ) -> Result<(), (OwnerError, String)>
    where
        Start: FnOnce() -> StartFuture,
        StartFuture: Future<Output = Result<S, (OwnerError, String)>>,
        End: FnOnce(S) -> EndFuture,
        EndFuture: Future<Output = Result<(), (OwnerError, String)>>,
    {
        let completion = Completion {
            status: self.inner.status.clone(),
        };
        let kind = Cell::new(OwnerError::Completion);
        let failed = |(error, report)| {
            kind.set(error);
            er_new!(RunErr::new(None), (error, report))
        };
        let running = self.run_prepared(
            async || match start().await {
                Ok(state) => Ok(state),
                Err(error) => Err(failed(error)),
            },
            async |state| {
                Some(match end(state).await {
                    Ok(()) => Ok(()),
                    Err(error) => Err(failed(error)),
                })
            },
        );
        let result = panic::original(running).await;

        match result {
            Ok(()) => {
                completion.succeed();
                Ok(())
            }
            Err((_, error)) => Err(completion.report(kind.get(), error)),
        }
    }

    #[cfg(feature = "std")]
    async fn run_step<T>(
        &self,
        phase: AktorPhase,
        future: LocalFuture<'_, T>,
    ) -> Result<T, panic::Payload> {
        panic::catch_pinned(future, |dropped, payload, secondary| {
            let id = self.fail(
                if dropped {
                    AktorPhase::Drop
                } else {
                    phase.clone()
                },
                er_new!(RunErr::new(None), panic_tree(payload)).into(),
            );
            if !secondary {
                self.lost(id);
            }
        })
        .await
    }

    pub(crate) async fn run_prepared<Start, StartFuture, End, EndFuture>(
        mut self,
        start: Start,
        end: End,
    ) -> Result<(), (Option<FailureId>, OwnerFailure)>
    where
        Start: FnOnce() -> StartFuture,
        StartFuture: Future<Output = ErResult<S, RunErr>>,
        End: FnOnce(S) -> EndFuture,
        EndFuture: Future<Output = Option<ErResult<(), RunErr>>>,
    {
        let inner = self.inner.clone();
        #[cfg(feature = "std")]
        inner
            .status
            .state
            .lock(|s| s.borrow_mut().phase = Some(Activity::Phase(AktorPhase::Start)));
        let starting = async {
            let status_changed = Event::listen(&inner.status.changed);
            let mut start = core::pin::pin!(async {
                inner
                    .status
                    .state
                    .lock(|s| s.borrow_mut().init = crate::InitState::Entered);
                if let Some(supervisor) = &self.supervisor {
                    supervisor.kill.init_evidence(crate::InitState::Entered);
                }
                start().await
            });

            poll_fn(|cx| {
                status_changed.register(cx);
                if inner.is_cancelled()
                    || inner
                        .status
                        .state
                        .lock(|status| status.borrow().group_stopped)
                {
                    return Poll::Ready(None);
                }

                start.as_mut().poll(cx).map(Some)
            })
            .await
        };

        #[cfg(feature = "std")]
        let started = self.run_step(AktorPhase::Start, Box::pin(starting)).await;
        #[cfg(feature = "std")]
        let started = match started {
            Ok(result) => result,
            Err(payload) => {
                let error = er_new!(RunErr::new(None), panic_tree(&payload)).into();

                if let Err(secondary) = panic::catch(
                    async {
                        self.inner.teardown(Err(error), None);
                    },
                    |_, secondary| {
                        self.diagnostic(
                            AktorPhase::Drop,
                            er_new!(RunErr::new(None), panic_tree(secondary)).into(),
                        );
                    },
                )
                .await
                {
                    self.dispose_panic(secondary);
                }
                self.armed = false;

                if self.supervisor.is_some() {
                    std::panic::resume_unwind(Box::new(panic::Reported(payload, None)));
                }
                std::panic::resume_unwind(payload);
            }
        };
        #[cfg(not(feature = "std"))]
        let started = starting.await;

        let Some(started) = started else {
            if inner.is_cancelled() {
                inner.mark_cut();
            } else {
                inner
                    .status
                    .state
                    .lock(|state| state.borrow_mut().cleanup_completed = true);
            }

            inner.teardown(Ok(()), None);
            self.armed = false;
            return Ok(());
        };

        let mut state = match started {
            Ok(state) => state,
            Err(error) => {
                let existing = error.top.id;
                let failure: OwnerFailure = error.into();
                let id = existing.or_else(|| self.fail(AktorPhase::Start, failure.clone()));
                self.lost(id);
                self.inner.status.state.lock(|status| {
                    let mut status = status.borrow_mut();
                    status.cleanup_completed = true;
                    if self.supervisor.is_some() && id.is_none() {
                        status.diagnostics.push(failure.clone());
                    }
                });
                #[cfg(feature = "std")]
                if let Some(payload) = self.dispose_hooks() {
                    self.dispose_panic(payload);
                }
                #[cfg(not(feature = "std"))]
                self.dispose_hooks();

                self.inner.teardown(Err(failure.clone()), None);
                self.armed = false;
                return Err((id, failure));
            }
        };

        #[cfg(feature = "std")]
        let mut primary = self.serve(&mut state).await;
        #[cfg(not(feature = "std"))]
        self.serve(&mut state).await;

        let ending = async {
            let end = async { end(state).await };
            let ended = if self.supervisor.is_some() {
                let changed = Event::listen(&inner.status.changed);
                let mut end = core::pin::pin!(end);
                poll_fn(|cx| {
                    changed.register(cx);
                    let progress = end.as_mut().poll(cx);
                    if progress.is_pending() && inner.is_cancelled() {
                        Poll::Ready(None)
                    } else {
                        progress
                    }
                })
                .await
            } else {
                end.await
            };
            let ran_out = ended.is_none();
            let result = ended
                .unwrap_or_else(|| Err(er_new!(RunErr::new(None), OwnerRunCause::EndTimedOut)));
            let result = match result {
                Ok(value) => Ok(value),
                Err(error) => {
                    let existing = error.top.id;
                    let failure: OwnerFailure = error.into();
                    let id = existing.or_else(|| self.fail(AktorPhase::End, failure.clone()));
                    self.remember(id);
                    Err((id, failure))
                }
            };

            self.inner.status.state.lock(|state| {
                let mut state = state.borrow_mut();
                state.ran_out |= ran_out;
                state.cleanup_completed = !ran_out;
                if let Err((_, error)) = &result {
                    #[cfg(feature = "std")]
                    if primary.is_some() {
                        state.diagnostics.push(error.clone());
                    }
                    if !ran_out {
                        state.cleanup_failure = Some(error.clone());
                    }
                }
            });
            result
        };
        #[cfg(feature = "std")]
        let cleaned = self.run_step(AktorPhase::End, Box::pin(ending)).await;
        #[cfg(feature = "std")]
        let result = match cleaned {
            Ok(result) => result,
            Err(payload) => {
                let panic = panic_tree(&payload);
                if primary.is_some() {
                    let diagnostic = er_new!(RunErr::new(None), panic_tree(&payload)).into();
                    self.inner
                        .status
                        .state
                        .lock(|state| state.borrow_mut().diagnostics.push(diagnostic));
                }

                if primary.is_none() {
                    primary = Some(payload);
                } else {
                    self.dispose_panic(payload);
                }

                Err((None, er_new!(RunErr::new(None), panic).into()))
            }
        };
        #[cfg(not(feature = "std"))]
        let result = ending.await;

        self.finish(
            result,
            #[cfg(feature = "std")]
            primary,
        )
        .await
    }

    async fn finish(
        &mut self,
        result: Result<(), (Option<FailureId>, OwnerFailure)>,
        #[cfg(feature = "std")] mut primary: ServeResult,
    ) -> Result<(), (Option<FailureId>, OwnerFailure)> {
        #[cfg(feature = "std")]
        if let Some(payload) = self.dispose_hooks() {
            if primary.is_none() {
                primary = Some(payload);
            } else {
                self.dispose_panic(payload);
            }
        }
        #[cfg(not(feature = "std"))]
        self.dispose_hooks();
        #[cfg(feature = "std")]
        let result = if let Some(payload) = &primary {
            Err((None, er_new!(RunErr::new(None), panic_tree(payload)).into()))
        } else {
            result
        };

        #[cfg(feature = "std")]
        if let Err(payload) = panic::catch(
            async {
                self.inner.teardown(
                    result
                        .as_ref()
                        .map(|_| ())
                        .map_err(|(_, error)| error.clone()),
                    None,
                );
            },
            |_, payload| {
                self.diagnostic(
                    AktorPhase::Drop,
                    er_new!(RunErr::new(None), panic_tree(payload)).into(),
                );
            },
        )
        .await
        {
            if primary.is_none() {
                primary = Some(payload);
            } else {
                self.dispose_panic(payload);
            }
        }
        #[cfg(not(feature = "std"))]
        self.inner.teardown(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|(_, error)| error.clone()),
            None,
        );
        self.armed = false;

        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            if self.supervisor.is_some() {
                std::panic::resume_unwind(Box::new(panic::Reported(payload, None)));
            }
            std::panic::resume_unwind(payload);
        }

        result
    }

    #[inline(never)]
    async fn serve(&mut self, state: &mut S) -> ServeResult {
        let inner = self.inner.clone();
        #[cfg(feature = "std")]
        let phase = |phase| {
            inner
                .status
                .state
                .lock(|s| s.borrow_mut().phase = Some(phase))
        };
        #[cfg(feature = "std")]
        phase(Activity::Phase(AktorPhase::Runner));
        for interval in &mut self.intervals {
            interval.arm();
        }

        self.inner
            .status
            .state
            .lock(|status| status.borrow_mut().ready = Some(Ok(())));
        self.inner.status.wake(&self.inner.status.changed);

        if let Some(supervisor) = &self.supervisor {
            supervisor.kill.init_evidence(crate::InitState::Ready);
        }
        let cancel_changed = Event::listen(&inner.status.changed);
        inner
            .status
            .state
            .lock(|s| s.borrow_mut().init = crate::InitState::Ready);
        #[cfg(feature = "std")]
        let supervisor = self.supervisor.clone();
        let mut running = Running {
            message: None,
            inner: inner.clone(),
            supervisor: self.supervisor.clone(),
        };
        let active = Cell::new(false);
        let serve = async {
            #[cfg(all(
                feature = "wasm_threads",
                target_family = "wasm",
                target_feature = "atomics"
            ))]
            let mut remaining = 32;

            loop {
                let work = poll_fn(|cx| self.poll_work(cx)).await;

                match work {
                    None => break,
                    Some(Work::Message(message)) => {
                        let message = running.message.insert(message);
                        #[cfg(feature = "std")]
                        phase(Activity::Call(message.operation));
                        active.set(true);
                        message
                            .job
                            .run(state, &mut self.hooks, message.operation)
                            .await;
                        drop(running.message.take());
                    }
                    Some(Work::Interval(index)) => {
                        #[cfg(feature = "std")]
                        phase(Activity::Phase(AktorPhase::Interval));
                        active.set(true);
                        let callback = self.hooks.intervals[self.intervals[index].callback].clone();
                        let work = callback.borrow_mut().take();

                        if let Some(mut work) = work {
                            let operation = AktorOperation::INTERVAL;

                            self.hooks.before(state, operation);
                            work.run(state).await;
                            self.hooks.after(state, operation);

                            let previous = callback.replace(Some(work));

                            drop(previous);
                        }

                        self.intervals[index].arm();
                    }
                }
                inner.completed.store(true, Ordering::Release);
                active.set(false);
                #[cfg(feature = "std")]
                phase(Activity::Phase(AktorPhase::Runner));

                #[cfg(all(
                    feature = "wasm_threads",
                    target_family = "wasm",
                    target_feature = "atomics"
                ))]
                {
                    remaining -= 1;

                    // Browser thread self wakes poll right back, so sleep(0) periodically to let timers fire.
                    if remaining == 0 {
                        remaining = 32;
                        crate::timeout::browser_sleep(core::time::Duration::ZERO).await;
                        continue;
                    }
                }

                let mut yielded = false;

                poll_fn(|cx| {
                    if yielded {
                        Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
            }
        };
        let serving = async {
            let mut serve = core::pin::pin!(serve);

            poll_fn(|cx| {
                cancel_changed.register(cx);

                let (cancelled, stuck) = inner.queue.lock(|queue| {
                    let queue = queue.borrow();
                    (queue.cancelled, queue.stuck.is_some())
                });
                if stuck {
                    return Poll::Ready(());
                }
                if cancelled {
                    if active.get()
                        || inner.queue.lock(|queue| {
                            let queue = queue.borrow();
                            !queue.ordinary.is_empty() || !queue.services.is_empty()
                        })
                    {
                        inner.mark_cut();
                    }
                    return Poll::Ready(());
                }

                serve.as_mut().poll(cx)
            })
            .await
        };
        #[cfg(feature = "std")]
        let mut primary = panic::catch_pinned(Box::pin(serving), |dropped, payload, secondary| {
            let at = if dropped {
                AktorPhase::Drop
            } else {
                inner
                    .status
                    .state
                    .lock(|s| s.borrow().phase.as_ref().map(Activity::phase))
                    .unwrap_or(AktorPhase::Runner)
            };
            if let Some(supervisor) = &supervisor {
                let id =
                    supervisor.fail(at, er_new!(RunErr::new(None), panic_tree(payload)).into());
                if !secondary && let Some(delivery) = supervisor.kill.delivery(id) {
                    inner.status.state.lock(|state| {
                        let mut state = state.borrow_mut();
                        state.lost.get_or_insert_with(|| delivery.clone());
                        state.returned.push(delivery);
                    });
                }
            } else if !secondary {
                let delivery = crate::Delivery::new(
                    FailureId::next(
                        #[cfg(aktor_host_producer)]
                        inner.producer,
                    ),
                    crate::types::Recorded::owner(er_new!(at, panic_tree(payload))),
                );
                inner.status.state.lock(|state| {
                    let mut state = state.borrow_mut();
                    state.lost.get_or_insert_with(|| delivery.clone());
                    state.returned.push(delivery);
                });
            }
        })
        .await
        .err();
        #[cfg(not(feature = "std"))]
        serving.await;

        #[cfg(feature = "embassy_cross_core")]
        if let Some(stuck) = inner.queue.lock(|queue| queue.borrow().stuck)
            && let Some(Supervisor {
                kill: crate::local::StopSignal::Local(_),
                ..
            }) = &self.supervisor
        {
            let id = self.fail(AktorPhase::Runner, er_new!(RunErr::new(None), stuck).into());
            self.lost(id);
        }

        if inner.status.state.lock(|s| s.borrow().cut_call) {
            let report: OwnerFailure = er_new!(RunErr::new(None), SHUTDOWN_CUT).into();
            let id = self.fail(AktorPhase::Runner, report.clone());
            self.lost(id);
            if self.supervisor.is_none() {
                inner
                    .status
                    .state
                    .lock(|state| state.borrow_mut().diagnostics.push(report));
            }
        }

        drop(running);
        self.inner.close();
        #[cfg(feature = "std")]
        if let Err(payload) = panic::catch(
            async {
                self.inner.discard_queued();
            },
            |_, payload| {
                self.diagnostic(
                    AktorPhase::Drop,
                    er_new!(RunErr::new(None), panic_tree(payload)).into(),
                );
            },
        )
        .await
        {
            if primary.is_none() {
                primary = Some(payload);
            } else {
                self.dispose_panic(payload);
            }
        }
        #[cfg(not(feature = "std"))]
        self.inner.discard_queued();

        #[cfg(feature = "std")]
        phase(Activity::Phase(AktorPhase::End));
        #[cfg(feature = "std")]
        {
            primary
        }
    }
}
#[cfg(feature = "std")]
type ServeResult = Option<Box<dyn core::any::Any + Send>>;
#[cfg(not(feature = "std"))]
type ServeResult = ();

struct Running<S> {
    message: Option<Message<S>>,
    inner: Arc<Inner<S>>,
    supervisor: Option<Supervisor>,
}

impl<S> Drop for Running<S> {
    fn drop(&mut self) {
        if self.message.is_some() {
            record_cancelled(
                &self.inner,
                self.supervisor.as_ref(),
                er_new!(RunErr::new(None), OwnerRunCause::OwnerCancelled).into(),
            );
        }
    }
}

fn record_cancelled<S>(inner: &Inner<S>, supervisor: Option<&Supervisor>, report: OwnerFailure) {
    if inner
        .status
        .state
        .lock(|state| state.borrow().lost.is_some())
    {
        return;
    }
    let receipt = match supervisor {
        Some(owner) if owner.kill.is_stopping() => owner
            .kill
            .driver_failure()
            .and_then(|id| owner.kill.delivery(id)),
        Some(owner) => owner.kill.delivery(owner.fail(AktorPhase::Runner, report)),
        None => Some(crate::Delivery::new(
            FailureId::next(
                #[cfg(aktor_host_producer)]
                inner.producer,
            ),
            crate::types::Recorded::CrossCore(report),
        )),
    };
    if let Some(receipt) = receipt {
        inner.status.state.lock(|state| {
            let mut state = state.borrow_mut();
            state.lost = Some(receipt.clone());
            state.returned.push(receipt);
        });
    }
}

impl<S> Drop for Owner<S> {
    fn drop(&mut self) {
        #[cfg(feature = "std")]
        let mut primary = self.dispose_hooks();
        #[cfg(not(feature = "std"))]
        self.dispose_hooks();

        if self.armed {
            let error: OwnerFailure =
                er_new!(RunErr::new(None), OwnerRunCause::OwnerCancelled).into();

            record_cancelled(&self.inner, self.supervisor.as_ref(), error.clone());
            #[cfg(feature = "std")]
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.inner.teardown(Err(error), None);
            })) {
                self.diagnostic(
                    AktorPhase::Drop,
                    er_new!(RunErr::new(None), panic_tree(&payload)).into(),
                );

                if primary.is_none() {
                    primary = Some(payload);
                } else {
                    self.dispose_panic(payload);
                }
            }
            #[cfg(not(feature = "std"))]
            self.inner.teardown(Err(error), None);
        }
        #[cfg(feature = "std")]
        for error in self
            .inner
            .status
            .state
            .lock(|s| s.borrow_mut().pending_drops.take().unwrap_or_default())
        {
            self.fail(AktorPhase::Drop, error);
        }
        #[cfg(feature = "std")]
        if let Some(payload) = primary {
            if std::thread::panicking() {
                self.dispose_panic(payload);
            } else if self.supervisor.is_some() {
                std::panic::resume_unwind(Box::new(panic::Reported(payload, None)));
            } else {
                std::panic::resume_unwind(payload);
            }
        }
    }
}

impl core::future::IntoFuture for Completion {
    type Output = Result<(), (OwnerError, String)>;
    type IntoFuture = core::pin::Pin<Box<dyn Future<Output = Self::Output> + Send>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.observe().await })
    }
}

#[derive(Clone, Copy, Er)]
pub(crate) struct RunErr {
    pub id: Option<FailureId>,
}

#[derive(Er)]
enum OwnerRunCause {
    StoppedDuringStart,
    EndTimedOut,
    OwnerCancelled,
    WorkDestroyed,
}

fn stopped_during_start() -> OwnerFailure {
    er_new!(RunErr::new(None), OwnerRunCause::StoppedDuringStart).into()
}

fn work_destroyed() -> OwnerFailure {
    er_new!(RunErr::new(None), OwnerRunCause::WorkDestroyed).into()
}

struct CompletionGuard {
    status: Arc<Status>,
    fallback: Option<OwnerFailure>,
    armed: bool,
}
impl Drop for CompletionGuard {
    fn drop(&mut self) {
        if self.armed {
            self.status
                .finish(Err(self.fallback.take().unwrap_or_else(work_destroyed)));
        }
    }
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use core::task::{Context, Waker};
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::Wake,
    };

    #[test]
    fn lost_session() -> ErTest {
        use crate::latest::Session;

        let (handle, mut owner) = channel::<()>(1).unwrap();
        let (sender, mut results) = (&handle).session(AktorOperation::INTERVAL, async |_, ()| {});
        let mut cx = Context::from_waker(Waker::noop());

        sender.send(());
        drop(owner.poll_work(&mut cx));
        er_assert_err!(ready(results.next()).er_test()?);

        sender.send(());
        assert!(owner.poll_work(&mut cx).is_pending());

        Ok(())
    }

    std::thread_local! {
        pub static LAST_HANDLE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
        pub static EMPTY_QUEUE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    fn ready<F: Future>(future: F) -> F::Output {
        let mut future = core::pin::pin!(future);

        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("available work did not finish"),
        }
    }

    #[test]
    fn panic_cleanup() -> ErTest {
        for setup in [false, true] {
            let mut group =
                crate::embassy::AktorGroup::with_grace(core::time::Duration::from_secs(1));
            let driver = group.listen().er_test()?;
            let (handle, mut owner) = channel::<u32>(1).unwrap();
            let completion = handle.completion();

            owner.manage("panicking actor".into(), group.killswitch());

            let request = AktorCrossCoreRequest::new(
                &handle,
                AktorOperation {
                    name: "panic",
                    caller: core::panic::Location::caller(),
                },
                Box::new(request::WriteBody(async |state: &mut u32, ()| {
                    *state = 7;
                    panic!("operation failed");
                })),
                (),
            );

            ready(request.cast()).er_test()?;

            let cleaned = Rc::new(RefCell::new(Vec::new()));
            let observed = cleaned.clone();
            let mut running = core::pin::pin!(owner.run_with(
                async move || {
                    if setup {
                        panic!("initialization failed");
                    }

                    Ok(0)
                },
                async move |state| {
                    let mut yielded = false;

                    poll_fn(|cx| {
                        if yielded {
                            Poll::Ready(())
                        } else {
                            yielded = true;
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        }
                    })
                    .await;
                    observed.borrow_mut().push(state);
                    Ok(())
                }
            ));
            let mut cx = Context::from_waker(Waker::noop());
            let mut failure = None;

            for _ in 0..4 {
                if let Err(payload) =
                    catch_unwind(AssertUnwindSafe(|| running.as_mut().poll(&mut cx)))
                {
                    failure = Some(payload);
                    break;
                }
            }

            let reason = if setup {
                "initialization failed"
            } else {
                "operation failed"
            };

            assert_eq!(&**cleaned.borrow(), if setup { &[][..] } else { &[7][..] });
            assert_eq!(failure.er_test()?.downcast_ref::<&str>(), Some(&reason));
            let (error, report) =
                er_assert_err!(ready(core::future::IntoFuture::into_future(completion)));
            assert!(matches!(error, OwnerError::Completion) && report.contains(reason));

            let report = drive(driver);

            assert!(report.failures[0].report().contains(reason));
        }

        Ok(())
    }

    #[derive(Default)]
    struct Wakes(AtomicUsize);
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn drive<F: Future>(future: F) -> F::Output {
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let mut future = core::pin::pin!(future);

        loop {
            if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
                return value;
            }

            assert_ne!(wakes.0.swap(0, Ordering::Relaxed), 0, "owner stalled");
        }
    }

    #[test]
    fn admission_wakes() {
        use crate::latest::Session;

        let (handle, mut owner) = channel::<()>(1).unwrap();
        let request = || {
            AktorCrossCoreRequest::new(
                &handle,
                AktorOperation::INTERVAL,
                Box::new(request::ReadBody(async |_: &(), ()| {})),
                (),
            )
        };
        let mut first = request();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(core::pin::Pin::new(&mut first).poll(&mut cx).is_pending());
        ready(first.cast()).unwrap();

        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut waiting = request();
        assert!(
            core::pin::Pin::new(&mut waiting)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );

        let (service, _results) = (&handle).session(AktorOperation::INTERVAL, async |_, ()| {});
        service.send(());
        owner.work_cursor = 1;
        drop(owner.poll_work(&mut cx));
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);

        drop(owner.poll_work(&mut cx));
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        ready(waiting.cast()).unwrap();
    }

    #[test]
    fn close_drain() -> ErTest {
        for explicit in [true, false] {
            let (handle, owner) = channel::<u32>(1).unwrap();
            let completion = handle.completion();
            let (send, empty) = std::sync::mpsc::channel();
            let producer = std::thread::spawn(move || {
                empty.recv().unwrap();
                let request = AktorCrossCoreRequest::new(
                    &handle,
                    AktorOperation {
                        name: "increment",
                        caller: core::panic::Location::caller(),
                    },
                    Box::new(request::WriteBody(async |state: &mut u32, ()| {
                        *state += 1;
                    })),
                    (),
                );

                ready(request.cast()).unwrap();

                if explicit {
                    drop(handle.shutdown());
                }
            });

            EMPTY_QUEUE.with(|action| {
                *action.borrow_mut() = Some(Box::new(move || {
                    send.send(()).unwrap();
                    producer.join().unwrap();
                }));
            });

            let cleaned = Rc::new(RefCell::new(None));
            let observed = cleaned.clone();
            drive(owner.run_with(
                async || Ok(0),
                async move |state| {
                    *observed.borrow_mut() = Some(state);
                    Ok(())
                },
            ))
            .er_test()?;

            ready(core::future::IntoFuture::into_future(completion)).er_test()?;
            assert_eq!(*cleaned.borrow(), Some(1), "accepted work was discarded");
        }

        Ok(())
    }

    #[test]
    fn weak_upgrade() -> ErTest {
        let (handle, owner) = channel::<u32>(1).unwrap();
        let weak = handle.downgrade();
        let survivor = weak.upgrade().er_test()?;

        drop(handle);

        let mut reply = ready(
            AktorCrossCoreRequest::new(
                &survivor,
                AktorOperation {
                    name: "increment",
                    caller: core::panic::Location::caller(),
                },
                Box::new(request::WriteBody(async |state: &mut u32, ()| {
                    *state += 1;
                    *state
                })),
                (),
            )
            .send(),
        );

        drop(survivor);

        drive(owner.run_with(async || Ok(0), async |_| Ok(()))).er_test()?;
        assert_eq!(reply.as_mut().unwrap().try_take(), Some(Ok(1)));

        let (handle, owner) = channel::<u32>(1).unwrap();
        let weak = handle.downgrade();
        let acquired = Rc::new(RefCell::new(None));
        let store = acquired.clone();

        LAST_HANDLE.with(|action| {
            *action.borrow_mut() = Some(Box::new(move || {
                *store.borrow_mut() = weak.upgrade();
            }));
        });

        drop(handle);

        if let Some(handle) = acquired.borrow_mut().take() {
            assert!(handle.inner.queue.lock(|queue| queue.borrow().open));
            drop(handle);
        }

        assert!(!owner.inner.queue.lock(|queue| queue.borrow().open));

        Ok(())
    }
}

#[cfg(test)]
mod arbitration_tests {
    use super::*;
    use core::task::{Context, Waker};

    struct Empty;
    impl Job<()> for Empty {
        fn run<'a>(
            &'a mut self,
            _: &'a mut (),
            _: &'a mut CallHooks<()>,
            _: AktorOperation,
        ) -> LocalFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    fn message() -> Message<()> {
        Message {
            operation: AktorOperation {
                name: "fairness",
                caller: core::panic::Location::caller(),
            },
            job: Box::new(Empty),
        }
    }

    #[test]
    fn work_classes() -> ErTest {
        for ordinary in [false, true] {
            let (_handle, mut owner) = channel::<()>(1).unwrap();

            owner.intervals.push(Interval {
                every: core::time::Duration::from_secs(1),
                callback: 0,
                ready: false,
                timer: None,
            });

            let mut cx = Context::from_waker(Waker::noop());
            let mut seen = [0; 3];

            for _ in 0..9 {
                if !owner.intervals[0].ready && owner.intervals[0].timer.is_none() {
                    let mut polls = 0;

                    owner.intervals[0].timer = Some(Box::pin(core::future::poll_fn(move |cx| {
                        polls += 1;

                        match polls {
                            1 => {
                                cx.waker().wake_by_ref();
                                Poll::Pending
                            }
                            2 => Poll::Ready(()),
                            _ => panic!("completed interval timer was polled again"),
                        }
                    })));
                }

                owner.inner.queue.lock(|queue| {
                    let mut queue = queue.borrow_mut();

                    if ordinary && queue.ordinary.is_empty() {
                        assert!(queue.ordinary.admit(false, message));
                    }

                    if queue.services.is_empty() {
                        queue.services.push_back(message());
                    }
                });

                let work = owner.poll_work(&mut cx);

                match work {
                    Poll::Ready(Some(Work::Interval(index))) => {
                        seen[2] += 1;
                        owner.intervals[index].ready = false;
                        owner.intervals[index].timer = None;
                    }
                    Poll::Ready(Some(Work::Message(message))) => {
                        let service = owner
                            .inner
                            .queue
                            .lock(|queue| queue.borrow().services.is_empty());

                        seen[usize::from(service)] += 1;
                        drop(message);
                    }
                    _ => panic!("ready work was skipped"),
                }
            }

            assert!(
                seen[1] > 0 && seen[2] > 0 && (!ordinary || seen[0] > 0),
                "classes did not progress: {seen:?}"
            );
        }

        Ok(())
    }
}
