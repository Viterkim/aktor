use super::*;
use crate::local;
use crate::setup::arguments::CallStart;
use crate::setup::arguments::LocalStart;
use kind::{BevyLocal, BevyTask};
use local::clock::AktorGroupClock;
#[cfg(target_family = "wasm")]
use local::clock::Browser as Clock;
#[cfg(not(target_family = "wasm"))]
use local::clock::Std as Clock;

impl<'pool, S: 'static, Args: 'static, Start, End, EM: 'static, SM, X> Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, BevyLocal<'pool>, End, (EM, SM)>
where
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
{
    type Inputs = Args;
    type Given = local::AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, local::LocalReady>;

    actor_fields!(BevyLocal<'pool>);

    fn launch(
        self,
        context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        let executor = this.kind.executor;
        let spawn = move |future| executor.spawn_local(future).detach();

        super::local::launch_local(
            this.kind.stuck,
            this,
            context,
            spawn,
            (
                |every| Clock::wait(Clock::deadline(every)),
                Clock::wait_until,
            ),
        )
    }
}

impl<'pool, S, Args: 'static + Send, Start, Fut, End, EM: 'static, SM, X> Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, BevyTask<'pool>, End, (EM, SM)>
where
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + InitShape<X::Err> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: AktorUserError<SM> + Send + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    type Inputs = Args;
    type Given = crate::AktorOnTask<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, group::SharedReady>;

    actor_fields!(BevyTask<'pool>);

    fn launch(
        self,
        context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, call, EM, SM);

        let executor = this.kind.executor;

        crate::task::start_on(this.kind.stuck, this, context.group, CLOCK, |future| {
            let (send, joined) = tokio::sync::oneshot::channel();
            executor
                .spawn(async move {
                    future.run().await;
                    let _ = send.send(());
                })
                .detach();
            crate::serve::TaskJoin::Bevy(joined)
        })
    }
}

#[cfg(not(target_family = "wasm"))]
const CLOCK: crate::serve::Clock = crate::serve::Clock::Std;
#[cfg(target_family = "wasm")]
const CLOCK: crate::serve::Clock = crate::serve::Clock::Browser;
