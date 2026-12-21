use super::{launch_local, readiness};
use crate::setup::arguments::LocalStart;
use crate::setup::{AktorAppError, InitShape, group::Launch};
use crate::{
    AktorConfigured, AktorExecution, AktorSetupError, AktorStart,
    local::AktorLocal,
    setup::{AktorLaunch, AktorStartContext, kind::TokioLocal},
};

impl<'a, S, Args: 'static, Start, End, EM: 'static, SM, X, Before, After> Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, TokioLocal<'a>, End, (EM, SM), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioLocal<'a> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioLocal<'a> as crate::setup::AktorMode>::Each<S>>,
    S: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorAppError<SM> + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = crate::local::LocalReady<Self::Given, X::Err>;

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

        let completion = crate::group::shutdown::wait_rollback(&context.group.killswitch());
        let (handle, ready) = launch_local(this, context, spawn, |duration| {
            crate::group::shutdown::timer(duration)
        })?;

        Ok(readiness(handle, ready, completion))
    }
}
