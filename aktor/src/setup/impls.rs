use super::*;
use crate::{
    AktorFailureInput, AktorRunning,
    quit::{Tree, only_stops_in},
    types::output::ReturnedErr,
};
use core::{
    ops::{Deref, DerefMut},
    panic::Location,
    task::{Context, Poll, ready},
};

impl<End, Signature> EndCallback<End, Signature> for () {
    type Function = End;
}

pub const DEFAULT_CAPACITY: usize = 64;

impl<S: 'static, Start, Kind: AktorMode, End, Signature> AktorNew<S, Start, Kind, End, Signature> {
    /// How many awaited calls fit in the queue (default 64). `.push()` skips the wait.
    pub fn capacity(self, capacity: usize) -> AktorConfigured<S, Start, Kind, End, Signature> {
        self.hooks(AktorHooks::NONE).capacity(capacity)
    }

    pub fn hooks(
        self,
        hooks: AktorHooks<S, Kind>,
    ) -> AktorConfigured<S, Start, Kind, End, Signature> {
        AktorConfigured {
            name: self.name,
            kind: self.kind,
            start: self.start,
            end: self.end,
            hooks,
            capacity: DEFAULT_CAPACITY,
        }
    }
}
impl<S: 'static, Start, Kind: AktorMode, End, Signature>
    AktorConfigured<S, Start, Kind, End, Signature>
{
    pub fn capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    pub fn hooks(mut self, hooks: AktorHooks<S, Kind>) -> Self {
        self.hooks = hooks;
        self
    }
}

impl<Group, Kind, S: 'static, Start, End, Signature> Launch<Group>
    for AktorNew<S, Start, Kind, End, Signature>
where
    Group: AktorSetupGroup,
    Kind: AktorMode,
    AktorConfigured<S, Start, Kind, End, Signature>: Launch<Group>,
{
    type Inputs = <AktorConfigured<S, Start, Kind, End, Signature> as Launch<Group>>::Inputs;
    type Given = <AktorConfigured<S, Start, Kind, End, Signature> as Launch<Group>>::Given;
    type Err = <AktorConfigured<S, Start, Kind, End, Signature> as Launch<Group>>::Err;
    type Shape = <AktorConfigured<S, Start, Kind, End, Signature> as Launch<Group>>::Shape;
    type Ready = <AktorConfigured<S, Start, Kind, End, Signature> as Launch<Group>>::Ready;

    const KIND: AktorExecution = Kind::EXECUTION;

    fn actor_name(&self) -> &str {
        &self.name
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        Ok(())
    }

    fn launch(
        self,
        context: AktorStartContext<Group>,
        inputs: Self::Inputs,
    ) -> AktorLaunch<Group, Self> {
        self.hooks(AktorHooks::NONE).launch(context, inputs)
    }
}

impl<S: 'static, Kind: AktorMode> AktorInterval<S, Kind> {
    pub fn new<Shape>(every: Duration, run: impl AktorIntervalShape<Kind, S, Shape>) -> Self {
        Self {
            every,
            run: run.boxed(super::seal::Token),
        }
    }
}

impl<S: 'static, Kind: AktorMode> AktorHooks<S, Kind> {
    pub const NONE: Self = Self {
        intervals: Vec::new(),
        before_each: None,
        after_each: None,
        turn: None,
    };
}

pub fn validate_fields<S: 'static, K: AktorMode>(
    capacity: usize,
    intervals: &[AktorInterval<S, K>],
) -> Result<(), AktorSetupError> {
    #[cfg(not(any(aktor_dedicated, feature = "bevy")))]
    let max = usize::MAX;
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    let max = match K::EXECUTION {
        AktorExecution::TokioThread
        | AktorExecution::TokioTask
        | AktorExecution::StdThread
        | AktorExecution::BevyTask => tokio::sync::Semaphore::MAX_PERMITS,
        AktorExecution::TokioLocal
        | AktorExecution::Task
        | AktorExecution::Local
        | AktorExecution::BrowserLocal
        | AktorExecution::BrowserThread
        | AktorExecution::BrowserShared
        | AktorExecution::BrowserWebWorker
        | AktorExecution::EmbassyLocal
        | AktorExecution::EmbassyCrossCore
        | AktorExecution::BevyLocal
        | AktorExecution::Custom => usize::MAX,
    };
    crate::impls::validate_capacity(capacity, max)?;

    if intervals.iter().any(|interval| interval.every.is_zero()) {
        return Err(AktorSetupError::ZeroInterval);
    }

    Ok(())
}

impl<T: Clone, G: AktorSetupGroup> Clone for AktorApp<T, G> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            app: G::clone_app(&self.app),
        }
    }
}

impl<T, G: AktorSetupGroup> Deref for AktorApp<T, G> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}
impl<T, G: AktorSetupGroup> DerefMut for AktorApp<T, G> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<G: AktorSetupGroup> AktorClosing<G> {
    fn for_app(owner: G::App, future: G::Completion) -> Self {
        Self {
            owner,
            future: Exclusive::new(future),
            #[cfg(aktor_shared_group)]
            waiter: None,
        }
    }

    /// List unfinished work, even past the shutdown deadline.
    pub fn running(&self) -> Vec<AktorRunning> {
        G::running(&self.owner)
    }
}

impl<G: AktorSetupGroup> Future for AktorClosing<G> {
    type Output = crate::AktorClosed;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let closed = ready!(Pin::new(&mut self.future).poll(cx));
        #[cfg(aktor_shared_group)]
        if let Some(waiter) = self.waiter.take() {
            waiter.mark_received();
        }

        Poll::Ready(closed.into_closed())
    }
}

impl<F> Exclusive<F> {
    pub fn new(future: F) -> Self {
        #[cfg(feature = "std")]
        return Self(parking_lot::Mutex::new(future));
        #[cfg(not(feature = "std"))]
        Self(future)
    }
}

impl<F: Future + Unpin> Future for Exclusive<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        #[cfg(feature = "std")]
        let future = self.get_mut().0.get_mut();
        #[cfg(not(feature = "std"))]
        let future = &mut self.get_mut().0;

        Pin::new(future).poll(cx)
    }
}

impl<T, G: AktorSetupGroup> AktorApp<T, G> {
    /// List running work in the app and its runners, even during shutdown.
    pub fn running(&self) -> Vec<AktorRunning> {
        G::running(&self.app)
    }

    /// Start closing the app immediately. With `AktorProcess::Exit` the process exits after `on_close`, so the
    /// future never resolves.
    pub fn close_now(&self) -> AktorClosing<G> {
        AktorClosing::for_app(G::clone_app(&self.app), G::close_app(&self.app))
    }

    /// Close the app and include your error in the report. If `on_close` has already started,
    /// `on_failure` gets the error instead. Either way `AktorProcess::Exit` exits with code 1.
    /// In `no_std` only the report you await here includes a late error.
    ///
    /// Use `aktor_run` in async code and `close_with` for a result you already have, like from Ctrl+C.
    ///
    /// An error that only reports stops from a normal quit won't fail shutdown or trigger `on_failure`.
    #[cfg_attr(
        not(feature = "std"),
        must_use = "await the report to see errors that arrive after on_close"
    )]
    #[track_caller]
    pub fn close_with<O, E: AktorUserError<Form, Err: 'static> + 'static, Form>(
        &self,
        result: Result<O, E>,
    ) -> AktorClosing<G> {
        let error = match result {
            Ok(_) => return self.close_now(),
            Err(error) => error,
        };

        #[cfg(aktor_dedicated)]
        let _unprinted = crate::report::Unprinted::new();
        let tree = Tree::of::<E::Err>(&error);
        let returned = || {
            let (error, report) = error.into_user_report();
            ReturnedErr {
                only_stops: only_stops_in(tree, &report),
                error,
                report,
            }
        };

        #[cfg(feature = "std")]
        let returned = crate::panic::catch(returned);
        #[cfg(not(feature = "std"))]
        let returned = Ok(returned());
        self.close_failed(returned, Location::caller())
    }

    pub(in crate::setup) fn close_failed<E>(
        &self,
        returned: Result<ReturnedErr<E>, starting::failed::Panicked>,
        caller: &'static Location<'static>,
    ) -> AktorClosing<G> {
        #[cfg(aktor_dedicated)]
        let _unprinted = crate::report::Unprinted::new();
        let source = crate::AktorFailureSource::AppFailed {
            error_type: core::any::type_name::<E>(),
        };

        let (failure, stop) = match returned {
            Ok(ReturnedErr {
                error,
                report,
                only_stops,
            }) => {
                let failure = source.er_save("application error", report);
                let dropped = drop_error(error).err().unwrap_or_default();
                let stop = only_stops && dropped.is_empty();
                (failure.er_add(dropped), stop)
            }
            #[cfg(feature = "std")]
            Err(payload) => (source.er_add(crate::panic::panic_report(payload)), false),
            #[cfg(not(feature = "std"))]
            Err(never) => match never {},
        };
        let failure = failure.er_at(caller);

        let passed_on = stop && G::asked_to_stop(&self.app);
        let failure = AktorFailureInput {
            uncounted: passed_on.then_some(crate::Uncounted::PassedOn),
            ..AktorFailureInput::from_tree(failure)
        };
        let closed = G::fail_app(&self.app, failure);
        AktorClosing::for_app(G::clone_app(&self.app), closed)
    }

    /// Wait for the close report without closing the app.
    pub fn closed(&self) -> AktorClosing<G> {
        AktorClosing::for_app(G::clone_app(&self.app), G::wait_until_closed(&self.app))
    }

    /// Wait for the app to close. Use `on_close` or [`closed`](Self::closed) for the report.
    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<T, G> {
        let closed = self.closed();
        async move { drop(closed.await) }
    }

    /// True when the close report is ready. The app can close between this check and a call.
    pub fn is_closed(&self) -> bool {
        G::is_closed(&self.app)
    }
}

#[cfg(aktor_shared_group)]
impl AktorApp {
    pub(in crate::setup) fn close_panicked(
        &self,
        payload: &crate::waker::Payload,
        caller: &'static Location<'static>,
    ) -> AktorClosing {
        let panicked =
            crate::AktorFailureSource::GroupDriver.er_add(crate::panic::panics_in(payload));
        let failure = AktorFailureInput::from_tree(panicked.er_at(caller));
        let closed = crate::AktorGroup::fail_app(&self.app, failure);
        AktorClosing::for_app(self.app.clone(), closed)
    }
}

#[cfg(aktor_works)]
impl<T> AktorApp<T> {
    /// Request a stop for the app's current threads and tasks. This excludes work in runners.
    pub fn stop_current(&self) {
        self.app.request_work_stop();
    }
}

#[cfg(aktor_works)]
impl<T> crate::AktorOwner for AktorApp<T> {
    fn owner(&self) -> crate::AktorKillSwitch {
        self.app.clone()
    }
}

shows! {
    [T, G: AktorSetupGroup] AktorApp<T, G>;
    [G: AktorSetupGroup] AktorClosing<G>;
    [S: 'static, Start, Kind: AktorMode, End, Signature] AktorNew<S, Start, Kind, End, Signature> (actor =>
        name: actor.name,
        kind: Kind::EXECUTION
    );
    [S: 'static, Start, Kind: AktorMode, End, Signature] AktorConfigured<S, Start, Kind, End, Signature> (actor =>
        name: actor.name,
        kind: Kind::EXECUTION,
        capacity: actor.capacity,
        hooks: actor.hooks
    );
    [S: 'static, Kind: AktorMode] AktorHooks<S, Kind> (hooks => intervals: hooks.intervals);
    [S: 'static, Kind: AktorMode] AktorInterval<S, Kind> (interval => every: interval.every);
}

#[cfg(all(test, aktor_tokio))]
mod tests {
    use super::*;

    #[test]
    fn invalid_fields() {
        let check = validate_fields::<(), AktorKind::TokioThread>;

        for capacity in [0, usize::MAX] {
            let invalid = check(capacity, &[]).unwrap_err();
            assert_eq!(invalid, AktorSetupError::InvalidCapacity(capacity));
        }

        let interval = AktorInterval::new(Duration::ZERO, async |_: &mut ()| {});
        let invalid = check(1, &[interval]).unwrap_err();
        assert_eq!(invalid, AktorSetupError::ZeroInterval);
    }
}
