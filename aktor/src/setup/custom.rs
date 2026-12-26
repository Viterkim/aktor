use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    AktorInbox, AktorJobOutput,
    local::{self, clock::AktorGroupClock},
};
use core::ops::AsyncFnOnce;

impl<S, Args, Start, Clock, Serve, RO, RunnerForm, End, EM, SM, X> Launch<local::AktorGroup<Clock>>
    for AktorConfigured<S, AktorStart<Start, Args>, kind::Custom<Serve>, End, (EM, SM, RunnerForm)>
where
    S: 'static,
    Args: 'static,
    EM: 'static,
    Clock: AktorGroupClock,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
    Serve: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RO + 'static,
    RO: AktorJobOutput<RunnerForm, Value = ()>,
{
    type Inputs = Args;
    type Given = local::AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, local::LocalReady>;

    actor_fields!(kind::Custom<Serve>);

    fn launch(
        self,
        context: AktorStartContext<local::AktorGroup<Clock>>,
        inputs: Args,
    ) -> AktorLaunch<local::AktorGroup<Clock>, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        super::driven::launch_custom(this, context, |kind| {
            (kind.stuck, local::runner(kind.serve))
        })
    }
}
