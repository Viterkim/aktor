use super::*;
use crate::AktorShutdownReport;
use core::task::Poll;

pub type AktorLaunch<Setup> = Result<
    Launched<<Setup as Member>::Group, <Setup as Member>::Pending, <Setup as Member>::Error>,
    StartFailure<<Setup as Member>::Error>,
>;

pub type Launched<G, P, E> = (P, AktorReady<G, E>, Vec<crate::ActorId>);

pub type OpenResult<A> =
    Result<(<A as Member>::Handles, <A as Member>::Opened), StartFailure<<A as Member>::Error>>;

pub trait Launch<Path = ()>: Member {
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>>;

    fn needs_tokio_group(&self, _: GroupCreation) -> bool;

    fn actor_name(&self, _: GroupCreation) -> &str;

    fn dependency(_: GroupCreation, pending: &Self::Pending) -> Self::Dependency;
    fn opened(_: GroupCreation, pending: Self::Pending) -> OpenResult<Self>;
    fn begin(&self, _: GroupCreation, group: &mut Self::Group) -> ErResult<(), AktorStartReason>;
    fn closed(_: GroupCreation, name: &str, group: &Self::Group) -> Self::Pending;
    fn launch(
        self,
        context: AktorStartContext<Self::Group>,
        inputs: Self::Inputs,
    ) -> AktorLaunch<Self>;
}

pub trait AktorSetupGroup: Sized + Unpin + StartScope {
    type AktorKillSwitch: Clone + Unpin;
    type Completion: Future<Output = AktorShutdownReport> + Unpin + 'static;
    /// Finishes once `start` returned. Native groups keep it `Send` so the started value can
    /// move between tasks.
    type Ready<E: 'static>: Future<Output = Result<(), StartFailure<E>>> + Unpin;

    type Grace;
    fn create(
        _: super::GroupCreation,
        #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
        grace: Self::Grace,
    ) -> Self;
    fn registration(&self) -> Self;
    fn clone_app(&self) -> Self {
        self.registration()
    }

    fn track_member(&mut self) {}
    fn validate_attempt(&self, name: &str, kind: AktorExecution);
    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId>;
    fn source_is_failure(_kill: &Self::AktorKillSwitch) -> bool {
        false
    }
    fn check_started(&self) -> ErResult<(), AktorGroupError>;
    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch;
    fn wait_until_closed(&self) -> Self::Completion;
    fn wait_rollback(&self) -> Self::Completion;
    fn stop(kill: &Self::AktorKillSwitch);
    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId;

    /// Stopped from outside or failed while a `start` was still running.
    fn startup_aborted(kill: &Self::AktorKillSwitch) -> bool;

    fn observe_ready<E: 'static>(
        ready: Self::Ready<E>,
        kill: Self::AktorKillSwitch,
        name: String,
    ) -> Self::Ready<E>;
    fn failed_ready<E: 'static>(failure: StartFailure) -> Self::Ready<E>;

    /// Ready once both are, the first failure wins.
    fn pair<A: 'static, B: 'static>(
        first: Self::Ready<A>,
        second: Self::Ready<B>,
        first_kill: Self::AktorKillSwitch,
        second_kill: Self::AktorKillSwitch,
    ) -> Self::Ready<AktorBranch<A, B>>;

    fn map_ready<A: 'static, B: 'static>(
        ready: Self::Ready<A>,
        map: impl FnOnce(A) -> B + Send + 'static,
    ) -> Self::Ready<B>;
}

pub(super) fn identify<G: AktorSetupGroup, E: 'static>(
    kill: &G::AktorKillSwitch,
    name: String,
    failure: &mut StartFailure<E>,
) {
    if failure.top.failure_id.is_none() {
        failure.top.failure_id = G::startup_id(kill);
    }
    if failure.top.reason != AktorStartReason::Stopping && failure.top.failure_id.is_none() {
        let source = crate::AktorFailureSource::actor(
            (),
            name,
            AktorExecution::Custom,
            crate::AktorPhase::Start,
        );
        let evidence = source.er_save("startup", failure.er_snapshot());
        failure.top.failure_id = Some(G::fail_startup(kill, evidence.into()));
    }
}

pub async fn observed<G: AktorSetupGroup, E: 'static>(
    ready: G::Ready<E>,
    kill: G::AktorKillSwitch,
    name: String,
) -> Result<(), StartFailure<E>> {
    if let Err(mut failure) = ready.await {
        identify::<G, E>(&kill, name, &mut failure);
        return Err(failure);
    }

    Ok(())
}

/// Waits for both. A failure with your own error in `init` is the reason and wins right away,
/// the other one usually just got stopped along with it.
pub async fn both<A, B>(
    mut first: impl Future<Output = Result<(), StartFailure<A>>> + Unpin,
    mut second: impl Future<Output = Result<(), StartFailure<B>>> + Unpin,
    first_primary: impl Fn() -> bool,
    second_primary: impl Fn() -> bool,
) -> Result<(), StartFailure<AktorBranch<A, B>>> {
    // Only failures without your error wait here, so nothing of `A` or `B` is held across a wait.
    let mut first_done: Option<Result<(), StartFailure>> = None;
    let mut second_done: Option<Result<(), StartFailure>> = None;

    let decided = core::future::poll_fn(|cx| {
        if first_done.is_none()
            && !second_primary()
            && let Poll::Ready(result) = Pin::new(&mut first).poll(cx)
        {
            match result {
                Ok(()) => first_done = Some(Ok(())),
                Err(error)
                    if first_primary() || (error.top.init.is_some() && !second_primary()) =>
                {
                    return Poll::Ready(Some(LaunchError::project(error, |init| {
                        init.map(AktorBranch::First)
                    })));
                }
                Err(error) => {
                    first_done = Some(Err(LaunchError::project(error, |_| None)));
                }
            }
        }

        if second_done.is_none()
            && !first_primary()
            && let Poll::Ready(result) = Pin::new(&mut second).poll(cx)
        {
            match result {
                Ok(()) => second_done = Some(Ok(())),
                Err(error)
                    if second_primary() || (error.top.init.is_some() && !first_primary()) =>
                {
                    return Poll::Ready(Some(LaunchError::project(error, |init| {
                        init.map(AktorBranch::Second)
                    })));
                }
                Err(error) => {
                    second_done = Some(Err(LaunchError::project(error, |_| None)));
                }
            }
        }

        match (&first_done, &second_done) {
            (Some(_), Some(_)) => Poll::Ready(None),
            (None, _) | (_, None) => Poll::Pending,
        }
    })
    .await;

    if let Some(error) = decided {
        return Err(error);
    }

    match (first_done, second_done) {
        (Some(Err(error)), _) | (_, Some(Err(error))) => Err(LaunchError::project(error, |init| {
            init.map(|never| match never {})
        })),
        (Some(Ok(())) | None, Some(Ok(())) | None) => Ok(()),
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
impl Member for () {
    type Inputs = ();

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::AktorGroup;
    type Handles = ();
    type Opened = ();
    type Pending = Self::Handles;
    type Error = core::convert::Infallible;
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
impl Launch for () {
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        Ok(())
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        ""
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        *pending
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((handle, ()))
    }

    fn begin(
        &self,
        _: GroupCreation,
        group: &mut crate::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        #[cfg(all(
            feature = "std_thread",
            not(feature = "tokio"),
            not(target_family = "wasm")
        ))]
        let started = group.start_standard();
        #[cfg(not(all(
            feature = "std_thread",
            not(feature = "tokio"),
            not(target_family = "wasm")
        )))]
        let started = group.start();
        started.er_with(|err| err.start_reason())
    }

    fn closed(_: GroupCreation, _: &str, _: &crate::AktorGroup) {}

    fn launch(self, _: AktorStartContext<crate::AktorGroup>, (): ()) -> AktorLaunch<Self> {
        Ok(((), Box::pin(async { Ok(()) }), Vec::new()))
    }
}

#[cfg(feature = "local")]
impl<Clock: crate::local::clock::AktorGroupClock> Member for kind::Local<Clock> {
    type Inputs = ();

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::local::AktorGroup<Clock>;
    type Handles = ();
    type Opened = ();
    type Pending = Self::Handles;
    type Error = core::convert::Infallible;
}

#[cfg(feature = "local")]
impl<Clock: crate::local::clock::AktorGroupClock> Launch for kind::Local<Clock> {
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        Ok(())
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        ""
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        *pending
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((handle, ()))
    }

    fn begin(
        &self,
        _: GroupCreation,
        group: &mut crate::local::AktorGroup<Clock>,
    ) -> ErResult<(), AktorStartReason> {
        group.spawn_driver(self.spawn.clone())
    }

    fn closed(_: GroupCreation, _: &str, _: &crate::local::AktorGroup<Clock>) {}

    fn launch(
        self,
        _: AktorStartContext<crate::local::AktorGroup<Clock>>,
        (): (),
    ) -> AktorLaunch<Self> {
        Ok(((), Box::pin(async { Ok(()) }), Vec::new()))
    }
}

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    all(
        any(feature = "browser_local", feature = "wasm_browser_workers"),
        target_family = "wasm",
        target_os = "unknown"
    )
))]
impl AktorSetupGroup for crate::AktorGroup {
    type AktorKillSwitch = crate::AktorKillSwitch;
    type Completion = AktorThreadFuture<AktorShutdownReport>;

    #[cfg(not(target_family = "wasm"))]
    type Ready<E: 'static> = AktorThreadFuture<Result<(), StartFailure<E>>>;
    #[cfg(target_family = "wasm")]
    type Ready<E: 'static> = crate::message::LocalFuture<'static, Result<(), StartFailure<E>>>;

    #[cfg(not(target_family = "wasm"))]
    type Grace = crate::AktorGrace;
    #[cfg(target_family = "wasm")]
    type Grace = Duration;

    fn create(
        _: super::GroupCreation,
        #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
        grace: Self::Grace,
    ) -> Self {
        #[cfg(not(target_family = "wasm"))]
        {
            Self::new_group(grace.duration, grace.stuck)
        }
        #[cfg(target_family = "wasm")]
        {
            Self::with_grace(grace)
        }
    }

    fn registration(&self) -> Self {
        self.new_registration()
    }

    fn track_member(&mut self) {
        self.track_member();
    }

    fn observe_ready<E: 'static>(
        ready: Self::Ready<E>,
        kill: Self::AktorKillSwitch,
        name: String,
    ) -> Self::Ready<E> {
        Box::pin(observed::<Self, E>(ready, kill, name))
    }

    fn failed_ready<E: 'static>(failure: StartFailure) -> Self::Ready<E> {
        Box::pin(async move {
            Err(LaunchError::project(failure, |init| {
                init.map(|never| match never {})
            }))
        })
    }

    fn validate_attempt(&self, name: &str, kind: AktorExecution) {
        self.killswitch().validate_attempt(name, kind);
    }

    fn startup_id(kill: &Self::AktorKillSwitch) -> Option<crate::FailureId> {
        kill.startup_id()
    }

    fn source_is_failure(kill: &Self::AktorKillSwitch) -> bool {
        kill.has_startup_failure()
    }

    fn check_started(&self) -> ErResult<(), AktorGroupError> {
        self.check_started()
    }

    fn killswitch(&self, _: crate::start_context::GroupCreation) -> Self::AktorKillSwitch {
        self.killswitch()
    }

    fn wait_until_closed(&self) -> Self::Completion {
        Box::pin(self.killswitch().wait_until_closed())
    }

    fn wait_rollback(&self) -> Self::Completion {
        Box::pin(crate::group::shutdown::wait_rollback(&self.killswitch()))
    }

    fn stop(kill: &Self::AktorKillSwitch) {
        kill.stop_with(crate::StopCause::Requested);
    }

    fn fail_startup(
        kill: &Self::AktorKillSwitch,
        failure: crate::AktorFailureInput,
    ) -> crate::FailureId {
        kill.fail_startup(failure)
    }

    fn startup_aborted(kill: &Self::AktorKillSwitch) -> bool {
        kill.is_startup_aborted()
    }

    fn pair<A: 'static, B: 'static>(
        first: Self::Ready<A>,
        second: Self::Ready<B>,
        first_kill: Self::AktorKillSwitch,
        second_kill: Self::AktorKillSwitch,
    ) -> Self::Ready<AktorBranch<A, B>> {
        Box::pin(both(
            first,
            second,
            move || Self::source_is_failure(&first_kill),
            move || Self::source_is_failure(&second_kill),
        ))
    }

    fn map_ready<A: 'static, B: 'static>(
        ready: Self::Ready<A>,
        map: impl FnOnce(A) -> B + Send + 'static,
    ) -> Self::Ready<B> {
        Box::pin(async move {
            match ready.await {
                Ok(()) => Ok(()),
                Err(error) => Err(LaunchError::project(error, |init| init.map(map))),
            }
        })
    }
}
