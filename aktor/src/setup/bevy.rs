use super::*;
use crate::local;
use crate::setup::arguments::CallStart;
use crate::setup::arguments::LocalStart;
use kind::{BevyLocal, BevyTask};
#[cfg(target_family = "wasm")]
use local::clock::Browser as Clock;
#[cfg(not(target_family = "wasm"))]
use local::clock::Std as Clock;

impl<'pool, S: 'static, Args: 'static, Start, End, EM: 'static, SM, X, Before, After>
    Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, BevyLocal<'pool>, End, (EM, SM), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<BevyLocal<'pool> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<BevyLocal<'pool> as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorAppError<SM> + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
{
    type Inputs = Args;
    type Given = local::AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = local::LocalReady<Self::Given, X::Err>;

    actor_fields!(BevyLocal<'pool>);

    fn launch(
        self,
        context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        let executor = this.kind.executor;
        let spawn = move |future| executor.spawn_local(future).detach();

        let completion = crate::group::shutdown::wait_rollback(&context.group.killswitch());
        let (handle, ready) = super::local::launch_local(this, context, spawn, |every| {
            use local::clock::AktorGroupClock;
            Clock::wait(Clock::deadline(every))
        })?;

        Ok(super::local::readiness(handle, ready, completion))
    }
}

impl<'pool, S, Args: 'static + Send, Start, Fut, End, EM: 'static, SM, X, Before, After>
    Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, BevyTask<'pool>, End, (EM, SM), Before, After>
where
    Before: crate::setup::closures::EachHook<<BevyTask<'pool> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<BevyTask<'pool> as crate::setup::AktorMode>::Each<S>>,
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + InitShape<X::Err> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: AktorAppError<SM> + Send + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    type Inputs = Args;
    type Given = crate::AktorTask<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::SharedReady<Self::Given, X::Err>;

    actor_fields!(BevyTask<'pool>);

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, call, EM, SM);

        let executor = this.kind.executor;

        let (handle, started) = crate::task::start_sync_on(
            this.kind.stuck,
            this,
            &mut context.group,
            CLOCK,
            |future| {
                let (send, joined) = tokio::sync::oneshot::channel();
                executor
                    .spawn(async move {
                        future.run().await;
                        let _ = send.send(());
                    })
                    .detach();
                crate::serve::TaskJoin::Bevy(joined)
            },
        )?;

        Ok(crate::task::ready(handle, started, context.group))
    }
}

#[cfg(not(target_family = "wasm"))]
const CLOCK: crate::serve::Clock = crate::serve::Clock::Std;
#[cfg(target_family = "wasm")]
const CLOCK: crate::serve::Clock = crate::serve::Clock::Browser;
