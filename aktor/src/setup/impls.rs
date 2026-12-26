use super::*;
use crate::AktorFailureInput;

impl<End, Signature> EndCallback<End, Signature> for () {
    type Function = End;
}

pub const DEFAULT_CAPACITY: usize = 64;

impl<S: 'static, Start, Kind: AktorMode, End, Signature> AktorNew<S, Start, Kind, End, Signature> {
    /// How many calls can queue before callers wait for a place (default 64).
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

impl<T: Clone, G: AktorSetupGroup> Clone for AktorMain<T, G> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            app: G::clone_app(&self.app),
        }
    }
}

impl<T, G: AktorSetupGroup> core::ops::Deref for AktorMain<T, G> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}
impl<T, G: AktorSetupGroup> core::ops::DerefMut for AktorMain<T, G> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<G: AktorSetupGroup> Future for AktorClosing<G> {
    type Output = crate::AktorClosed;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        let closed = core::task::ready!(Pin::new(&mut self.future).poll(cx));
        #[cfg(aktor_shared_group)]
        if let Some(asks) = self.asks.take() {
            asks.heard();
        }

        core::task::Poll::Ready(closed.into_closed())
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

    fn poll(self: Pin<&mut Self>, cx: &mut core::task::Context<'_>) -> core::task::Poll<F::Output> {
        #[cfg(feature = "std")]
        let future = self.get_mut().0.get_mut();
        #[cfg(not(feature = "std"))]
        let future = &mut self.get_mut().0;

        Pin::new(future).poll(cx)
    }
}

impl<T, G: AktorSetupGroup> AktorMain<T, G> {
    /// Closing starts as soon as you call this. With `AktorProcess::Exit` the process exits after `on_close`, so the
    /// future never resolves.
    pub fn close_now(&self) -> AktorClosing<G> {
        AktorClosing {
            future: Exclusive::new(G::close_app(&self.app)),
            #[cfg(aktor_shared_group)]
            asks: None,
        }
    }

    /// Closes the app with any `Err` in the report. With `AktorProcess::Exit` an error means exit code 1, unless
    /// somebody already asked the app to close.
    #[cfg_attr(
        not(feature = "std"),
        must_use = "await the report to see errors that arrive after on_close"
    )]
    #[track_caller]
    pub fn close_with<O, E: AktorUserError<Form>, Form>(
        &self,
        result: Result<O, E>,
    ) -> AktorClosing<G> {
        let error = match result {
            Ok(_) => return self.close_now(),
            Err(error) => error,
        };
        // The app can be closing already. Its exit waits for this error, also while we still format it.
        #[cfg(aktor_dedicated)]
        let _unprinted = crate::report::Unprinted::new();
        let source = crate::AktorFailureSource::AppFailed {
            error_type: core::any::type_name::<E::Err>(),
        };

        #[cfg(feature = "std")]
        let failure = {
            use crate::panic::{dispose_with, drop_error, panics_in};

            match crate::panic::catch(|| error.into_user_report()) {
                Ok((error, report)) => source
                    .er_save("what you closed it with", report)
                    .er_add(drop_error(error).err().unwrap_or_default()),
                Err(payload) => {
                    let mut panics = panics_in(&payload);
                    dispose_with(payload, |nested| panics.extend(panics_in(nested)));
                    source.er_add(panics)
                }
            }
        };
        #[cfg(not(feature = "std"))]
        let failure = source.er_save("what you closed it with", error.into_user_report().1);

        let closed = G::fail_app(&self.app, AktorFailureInput::from_tree(failure));
        AktorClosing {
            future: Exclusive::new(closed),
            #[cfg(aktor_shared_group)]
            asks: None,
        }
    }

    /// Waits until somebody closes it and says how that went.
    pub fn closed(&self) -> AktorClosing<G> {
        AktorClosing {
            future: Exclusive::new(G::wait_until_closed(&self.app)),
            #[cfg(aktor_shared_group)]
            asks: None,
        }
    }
    /// Only waits. How it went is in `on_close`, or ask [`closed`](Self::closed).
    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<T, G> {
        let closed = self.closed();
        async move { drop(closed.await) }
    }

    /// True when [`closed`](Self::closed) would come right back, so it's still false while the app closes. Don't ask
    /// this before a call, it can close right after.
    pub fn is_closed(&self) -> bool {
        G::is_closed(&self.app)
    }
}

#[cfg(aktor_shared_group)]
impl<T> crate::start_context::Application for AktorMain<T> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.app.clone()
    }
}

shows! {
    [T, G: AktorSetupGroup] AktorMain<T, G>;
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
