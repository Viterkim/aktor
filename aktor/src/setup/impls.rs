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

pub(crate) fn pair_start<S, Start, X, E>(
    start: Start,
) -> impl AsyncFnOnce() -> Result<S, (E, String)>
where
    Start: AsyncFnOnce() -> Result<S, X>,
    X: Into<(E, String)>,
{
    async move || match start().await {
        Ok(state) => Ok(state),
        Err(error) => Err(error.into()),
    }
}

#[cfg(any(feature = "bevy", all(feature = "tokio", not(target_family = "wasm"))))]
pub(crate) fn pair_start_fn<Start, Fut, E>(start: Start) -> impl FnOnce() -> PairStart<Fut, E>
where
    Start: FnOnce() -> Fut,
{
    move || PairStart {
        started: Box::pin(start()),
        error: core::marker::PhantomData,
    }
}

#[cfg(any(feature = "bevy", all(feature = "tokio", not(target_family = "wasm"))))]
pub(crate) struct PairStart<Fut, E> {
    started: core::pin::Pin<Box<Fut>>,
    error: core::marker::PhantomData<fn() -> E>,
}
#[cfg(any(feature = "bevy", all(feature = "tokio", not(target_family = "wasm"))))]
impl<Fut, S, X, E> Future for PairStart<Fut, E>
where
    Fut: Future<Output = Result<S, X>>,
    X: Into<(E, String)>,
{
    type Output = Result<S, (E, String)>;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        self.started.as_mut().poll(cx).map(|result| match result {
            Ok(state) => Ok(state),
            Err(error) => Err(error.into()),
        })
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
        before_each: (),
        after_each: (),
    };
}

pub fn validate_fields<'a, S: 'static, K: AktorMode>(
    name: &'a str,
    capacity: usize,
    intervals: &[AktorInterval<S, K>],
) -> Result<(), InvalidMember<'a>> {
    let invalid = |error| InvalidMember {
        name,
        kind: K::EXECUTION,
        error,
    };
    if capacity == 0 || capacity > K::MAX_CAPACITY {
        return Err(invalid(AktorSetupError::InvalidCapacity(capacity)));
    }

    if intervals.iter().any(|interval| interval.every.is_zero()) {
        return Err(invalid(AktorSetupError::ZeroInterval));
    }

    Ok(())
}

impl<H: Clone, G: AktorSetupGroup> Clone for AktorStarted<H, G> {
    fn clone(&self) -> Self {
        Self {
            handles: self.handles.clone(),
            group: self.group.clone_app(),
        }
    }
}

impl<H, G> core::ops::Deref for AktorStarted<H, G> {
    type Target = H;

    fn deref(&self) -> &H {
        &self.handles
    }
}

impl<H, G: AktorSetupGroup, E, O, P> Unpin for StartReceipt<H, G, E, O, P> {}
impl<H, G: AktorSetupGroup, E, O, P> StartReceipt<H, G, E, O, P> {
    fn rollback(&mut self, error: StartFailure<E>) {
        G::stop(&self.group.killswitch(GroupCreation));
        let completion = self.group.wait_rollback();
        self.stage = StartStage::Rollback(error, completion);
    }
}

impl<H, G: AktorSetupGroup, E, O, P> Drop for StartReceipt<H, G, E, O, P> {
    fn drop(&mut self) {
        match self.stage {
            StartStage::Starting(..) | StartStage::Rollback(..) | StartStage::Polling => {
                self.group.abandon_start(GroupCreation);
                G::stop(&self.group.killswitch(GroupCreation));
            }
            StartStage::Done => {}
        }
    }
}

impl<H, G: AktorSetupGroup, E, O, P> Future for StartReceipt<H, G, E, O, P> {
    type Output = Result<(AktorStarted<H, G>, O), (AktorStartError<E>, String)>;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        poll_launch(&mut self, cx).map(|result| {
            result.map(|(actors, opened)| {
                let registration = self.group.registration();
                let group = core::mem::replace(&mut self.group, registration);
                (
                    AktorStarted {
                        handles: actors,
                        group,
                    },
                    opened,
                )
            })
        })
    }
}

type Launched<H, O, E> = Result<(H, O), (AktorStartError<E>, String)>;

pub fn poll_launch<H, G: AktorSetupGroup, E, O, P>(
    receipt: &mut StartReceipt<H, G, E, O, P>,
    cx: &mut core::task::Context<'_>,
) -> core::task::Poll<Launched<H, O, E>> {
    use core::task::Poll;

    loop {
        match core::mem::replace(&mut receipt.stage, StartStage::Polling) {
            StartStage::Starting(actors, mut ready) => match Pin::new(&mut ready).poll(cx) {
                Poll::Pending => {
                    receipt.stage = StartStage::Starting(actors, ready);
                    return Poll::Pending;
                }
                Poll::Ready(result) => {
                    match result.and_then(|()| (receipt.commit)(&mut receipt.group, actors)) {
                        Ok(opened) => {
                            receipt.stage = StartStage::Done;
                            return Poll::Ready(Ok(opened));
                        }
                        Err(error) => receipt.rollback(error),
                    }
                }
            },

            StartStage::Rollback(error, mut report) => match Pin::new(&mut report).poll(cx) {
                Poll::Pending => {
                    receipt.stage = StartStage::Rollback(error, report);
                    return Poll::Pending;
                }
                Poll::Ready(_) => {
                    let report = receipt.group.accept_failure();
                    receipt.stage = StartStage::Done;
                    return Poll::Ready(Err(receipt::failed(error, report)));
                }
            },

            stage @ (StartStage::Done | StartStage::Polling) => {
                receipt.stage = stage;
                panic!("startup future polled after completion");
            }
        }
    }
}

impl<Group: AktorSetupGroup> Clone for AktorStartContext<Group> {
    fn clone(&self) -> Self {
        Self {
            group: self.group.registration(),
            prerequisites: self.prerequisites.clone(),
            caller: self.caller,
        }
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
        return Self(std::sync::Mutex::new(future));
        #[cfg(not(feature = "std"))]
        Self(future)
    }
}

impl<F: Future + Unpin> Future for Exclusive<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut core::task::Context<'_>) -> core::task::Poll<F::Output> {
        #[cfg(feature = "std")]
        let future = self
            .get_mut()
            .0
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        #[cfg(not(feature = "std"))]
        let future = &mut self.get_mut().0;

        Pin::new(future).poll(cx)
    }
}

impl<E, X: Into<(E, String)>> AktorAppError<(E,)> for X {
    type Error = E;

    fn into_report(self) -> (E, String) {
        self.into()
    }
}
impl<X: core::fmt::Debug + core::fmt::Display> AktorAppError<()> for X {
    type Error = X;

    fn into_report(self) -> (X, String) {
        let report = alloc::format!("{self:?}");
        (self, report)
    }
}

impl<H, G: AktorSetupGroup> AktorStarted<H, G> {
    /// Starts closing now and returns the wait, which stays pending with `AktorProcess::End` because the process exits after `on_close`.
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
    pub fn close_with<T, E: AktorAppError<Form>, Form>(
        &self,
        result: Result<T, E>,
    ) -> AktorClosed<G> {
        let error = match result {
            Ok(_) => return self.close_now(),
            Err(error) => error,
        };
        let source = crate::AktorFailureSource::AppFailed {
            error_type: core::any::type_name::<E::Error>(),
        };

        #[cfg(feature = "std")]
        let failure = {
            use crate::panic::{dispose_with, drop_error, panic_tree};
            use std::panic::{AssertUnwindSafe, catch_unwind};

            match catch_unwind(AssertUnwindSafe(|| error.into_report())) {
                Ok((error, report)) => source.er_save("error", report).er_add(drop_error(error)),
                Err(payload) => {
                    let mut panics = alloc::vec![panic_tree(&payload)];
                    dispose_with(payload, |nested| panics.push(panic_tree(nested)));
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

/// Start an actor app. Await it to get the handles and any opened values.
pub fn aktor_start<T, Path>(setup: T) -> AktorStarting<T::Actors>
where
    T: AktorMainSetup<Path>,
{
    setup.launch_group(GroupCreation)
}

pub trait AktorMainSetup<M> {
    type Actors: Member;

    fn launch_group(self, token: GroupCreation) -> AktorStarting<Self::Actors>;
}

impl<S, F, O, M, Path, Grace, E> AktorMainSetup<(M, Path, E)> for AktorSetup<S, F, O, Grace>
where
    S: AktorActors<Path>,
    S::Group: shutdown::AktorShutdown<F, O, M> + group::Create<Grace, E>,
    F: FnOnce(crate::AktorShutdownReport) -> O + 'static,
{
    type Actors = S;

    fn launch_group(self, token: GroupCreation) -> AktorStarting<S> {
        let group = group::Create::create(
            token,
            #[cfg(aktor_host_producer)]
            self.producer,
            self.grace,
        );

        start_group::<Path, _, _, _, _>(group, self.actors, self.on_close, |_| true)
    }
}

#[track_caller]
pub fn start_group<Path, Setups, Shutdown, ShutdownOutput, ShutdownMode>(
    mut group: Setups::Group,
    actors: Setups,
    shutdown: Shutdown,
    register: impl FnOnce(&Setups::Group) -> bool,
) -> AktorStarting<Setups>
where
    Setups: Member<Inputs = ()> + Launch<Path>,
    Setups::Group: shutdown::AktorShutdown<Shutdown, ShutdownOutput, ShutdownMode>,
    Shutdown: FnOnce(crate::AktorShutdownReport) -> ShutdownOutput + 'static,
{
    let caller = core::panic::Location::caller();
    group.begin_start(GroupCreation);
    let kill = group.killswitch(GroupCreation);
    let name = String::from(actors.actor_name(GroupCreation));
    let launched = (|| {
        shutdown::AktorShutdown::on_shutdown(&group, shutdown)
            .er_with(|error| LaunchError::new(error.start_reason()))?;
        if let Err(cause) = Setups::begin(&actors, GroupCreation, &mut group) {
            let reason = cause.top;
            let id = Setups::Group::startup_id(&kill).unwrap_or_else(|| {
                let source = crate::AktorFailureSource::GroupDriver;
                Setups::Group::fail_startup(
                    &kill,
                    AktorFailureInput::from_tree(source.er_save("startup", cause.er_snapshot())),
                )
            });
            let mut failure = LaunchError::new(reason);
            failure.failure_id = Some(id);
            return Err(er_new!(failure, cause));
        }
        if !register(&group) {
            return Err(er_new!(LaunchError::new(AktorStartReason::Stopping)));
        }
        validate::<Path, _>(&actors, &group)?;
        Setups::launch(
            actors,
            AktorStartContext {
                group: group.registration(),
                prerequisites: Vec::new(),
                caller,
            },
            (),
        )
    })();

    starting::<Path, Setups>(group, launched, name)
}

pub fn validate<Path, S: Launch<Path>>(
    setup: &S,
    group: &S::Group,
) -> Result<(), StartFailure<S::Error>> {
    if let Err(invalid) = setup.validate(GroupCreation) {
        let reason = AktorStartReason::InvalidSetup(invalid.error);
        return Err(validation_error(
            group,
            invalid.name,
            invalid.kind,
            er_new!(reason),
        ));
    }
    Ok(())
}

pub fn starting<Path, S: Launch<Path>>(
    group: S::Group,
    launched: AktorLaunch<S>,
    name: String,
) -> AktorStarting<S> {
    let kill = group.killswitch(GroupCreation);
    let stage = match launched {
        Ok((handles, ready, _)) => {
            StartStage::Starting(handles, S::Group::observe_ready(ready, kill, name))
        }
        Err(mut error) => {
            group::identify::<S::Group, _>(&kill, name, &mut error);

            S::Group::stop(&kill);
            let completion = group.wait_rollback();
            StartStage::Rollback(error, completion)
        }
    };

    StartReceipt {
        group,
        stage,
        commit: commit::<Path, S>,
    }
}

fn commit<Path, S: Launch<Path>>(
    group: &mut S::Group,
    pending: S::Pending,
) -> group::OpenResult<S> {
    let opened = S::opened(GroupCreation, pending)?;
    if group.commit_start() {
        return Ok(opened);
    }

    #[cfg(feature = "std")]
    S::discard_opened(group, opened);

    er_bail!(LaunchError::new(AktorStartReason::Stopping))
}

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
    let evidence = source.er_save("startup", cause.er_snapshot());
    failure.failure_id = Some(Group::fail_startup(
        &group.killswitch(GroupCreation),
        AktorFailureInput::from_tree(evidence),
    ));
    er_new!(failure, cause)
}

#[cfg(aktor_shared_group)]
impl<A> crate::start_context::Application for AktorStarted<A, crate::AktorGroup> {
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
            let invalid = check("db", capacity, &[]).unwrap_err();
            assert_eq!(invalid.error, AktorSetupError::InvalidCapacity(capacity));
        }

        let interval = AktorInterval::new(Duration::ZERO, async |_: &mut ()| {});
        let invalid = check("db", 1, &[interval]).unwrap_err();
        assert_eq!(invalid.error, AktorSetupError::ZeroInterval);
    }
}
