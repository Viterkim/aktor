use super::launch_local;
use crate::setup::arguments::LocalStart;
use crate::setup::{
    AktorUserError, InitShape,
    group::{Launch, Starting},
    intervals::Sleep,
};
use crate::{
    AktorConfigured, AktorExecution, AktorSetupError, AktorStart,
    local::{AktorLocal, hooks::WaitUntil},
    setup::{AktorLaunch, AktorStartContext, kind::TokioLocal},
};

impl<'a, S, Args: 'static, Start, End, EM: 'static, SM, X> Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, TokioLocal<'a>, End, (EM, SM)>
where
    S: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = Starting<Self::Given, crate::local::LocalReady>;

    actor_fields!(TokioLocal<'a>);

    fn launch(
        self,
        context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        let executor = this.kind.executor;
        let spawn = move |future| {
            executor.spawn_local(future);
        };

        let clock: (Sleep, WaitUntil) = (
            |duration| crate::group::shutdown::timer(duration),
            |at| crate::group::shutdown::timer_at_instant(at),
        );

        launch_local(this.kind.stuck, this, context, spawn, clock)
    }
}
