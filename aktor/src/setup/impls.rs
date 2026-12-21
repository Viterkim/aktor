use super::*;
use crate::AktorFailureInput;

impl<End, Signature> EndCallback<End, Signature> for () {
    type Function = End;
}

const DEFAULT_CAPACITY: usize = 64;

impl<S: 'static, Start, Kind: AktorMode, End, Signature> AktorNew<S, Start, Kind, End, Signature> {
    /// How many calls can queue before callers wait for a place (default 64).
    pub fn capacity(self, capacity: usize) -> AktorConfigured<S, Start, Kind, End, Signature> {
        self.hooks(AktorHooks::NONE).capacity(capacity)
    }

    pub fn hooks<Before, After>(
        self,
        hooks: AktorHooks<S, Kind, Before, After>,
    ) -> AktorConfigured<S, Start, Kind, End, Signature, Before, After> {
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
impl<S: 'static, Start, Kind: AktorMode, End, Signature, Before, After>
    AktorConfigured<S, Start, Kind, End, Signature, Before, After>
{
    pub fn capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    pub fn hooks<B, A>(
        self,
        hooks: AktorHooks<S, Kind, B, A>,
    ) -> AktorConfigured<S, Start, Kind, End, Signature, B, A> {
        AktorConfigured {
            name: self.name,
            kind: self.kind,
            start: self.start,
            end: self.end,
            hooks,
            capacity: self.capacity,
        }
    }
}

bare!(
    [Kind, S: 'static, Start, End, Signature]
    AktorNew<S, Start, Kind, End, Signature> => AktorConfigured<S, Start, Kind, End, Signature>,
    actor => actor.hooks(AktorHooks::NONE)
);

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
        before_each: (),
        after_each: (),
    };
}

pub fn validate_fields<S: 'static, K: AktorMode>(
    capacity: usize,
    intervals: &[AktorInterval<S, K>],
) -> Result<(), AktorSetupError> {
    if capacity == 0 || capacity > K::MAX_CAPACITY {
        return Err(AktorSetupError::InvalidCapacity(capacity));
    }

    if intervals.iter().any(|interval| interval.every.is_zero()) {
        return Err(AktorSetupError::ZeroInterval);
    }

    Ok(())
}

impl<T: Clone, G: AktorSetupGroup> Clone for AktorMain<T, G> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            group: self.group.clone_app(),
        }
    }
}

impl<T, G> core::ops::Deref for AktorMain<T, G> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}
impl<T, G> core::ops::DerefMut for AktorMain<T, G> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<G: AktorSetupGroup> Future for AktorClosed<G> {
    type Output = crate::AktorShutdownReport;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        Pin::new(&mut self.future).poll(cx)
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
    /// Closing starts as soon as you call this. With `AktorProcess::End` the process exits after `on_close`, so the future never resolves.
    pub fn close_now(&self) -> AktorClosed<G> {
        G::stop(&self.group.killswitch(GroupCreation));
        self.wait_until_closed()
    }

    /// Close the app and include any `Err` in the report. With `AktorProcess::End` an error means exit code 1.
    #[cfg_attr(
        not(feature = "std"),
        must_use = "await the report to see errors that arrive after on_close"
    )]
    #[track_caller]
    pub fn close_with<O, E: AktorAppError<Form>, Form>(
        &self,
        result: Result<O, E>,
    ) -> AktorClosed<G> {
        let error = match result {
            Ok(_) => return self.close_now(),
            Err(error) => error,
        };
        let source = crate::AktorFailureSource::AppFailed {
            error_type: core::any::type_name::<E::Err>(),
        };

        #[cfg(feature = "std")]
        let failure = {
            use crate::panic::{dispose_with, drop_error, panic_texts};
            use std::panic::{AssertUnwindSafe, catch_unwind};

            match catch_unwind(AssertUnwindSafe(|| error.into_report())) {
                Ok((error, report)) => source
                    .er_save("error", report)
                    .er_add(drop_error(error).err().unwrap_or_default()),
                Err(payload) => {
                    let mut panics = panic_texts(&payload);
                    dispose_with(payload, |nested| panics.extend(panic_texts(nested)));
                    source.er_add(panics)
                }
            }
        };
        #[cfg(not(feature = "std"))]
        let failure = source.er_save("error", error.into_report().1);

        let closed = self.group.fail(AktorFailureInput::from_tree(failure));
        AktorClosed {
            future: Exclusive::new(closed),
        }
    }

    pub fn wait_until_closed(&self) -> AktorClosed<G> {
        AktorClosed {
            future: Exclusive::new(self.group.wait_until_closed()),
        }
    }
}

#[track_caller]
pub fn validation_error<Group: AktorSetupGroup, E: 'static>(
    group: &Group,
    actor: &str,
    kind: AktorExecution,
    cause: ErTree<AktorStartReason>,
) -> StartFailure<E> {
    group.validate_attempt(actor, kind);
    let mut failure = LaunchError::new(cause.top);
    let source = crate::AktorFailureSource::Actor {
        id: (),
        name: actor.into(),
        kind,
        phase: crate::AktorPhase::Start,
    };
    #[cfg(target_has_atomic = "ptr")]
    let cause = cause.er_share();
    #[cfg(target_has_atomic = "ptr")]
    let evidence = source.er_add(cause.clone());
    #[cfg(not(target_has_atomic = "ptr"))]
    let evidence = source.er_save("startup", cause.er_snapshot());

    failure.failure_id = Some(Group::fail_startup(
        &group.killswitch(GroupCreation),
        AktorFailureInput::from_tree(evidence),
    ));
    er_new!(failure, cause)
}

#[cfg(aktor_shared_group)]
impl<T> crate::start_context::Application for AktorMain<T> {
    fn application(&self, _: crate::start_context::GroupCreation) -> crate::AktorKillSwitch {
        self.group.killswitch()
    }
}

#[cfg(all(test, feature = "tokio", not(target_family = "wasm")))]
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
