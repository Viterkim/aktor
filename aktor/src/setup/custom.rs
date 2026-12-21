use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    AktorInbox, AktorJobOutput,
    local::{self, clock::AktorGroupClock},
};
use core::ops::AsyncFnOnce;

impl<S, Args, Start, Clock, Runner, RO, RunnerForm, End, EM, SM, X, Before, After>
    Launch<local::AktorGroup<Clock>>
    for AktorConfigured<
        S,
        AktorStart<Start, Args>,
        kind::Custom<Runner>,
        End,
        (EM, SM, RunnerForm),
        Before,
        After,
    >
where
    S: 'static,
    Args: 'static,
    EM: 'static,
    Before: crate::setup::closures::EachHook<<kind::Custom<Runner> as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<kind::Custom<Runner> as crate::setup::AktorMode>::Each<S>>,
    Clock: AktorGroupClock,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorAppError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
    Runner: for<'a> AsyncFnOnce(AktorInbox<'a, S>) -> RO + 'static,
    RO: AktorJobOutput<RunnerForm, Value = ()>,
{
    type Inputs = Args;
    type Given = local::AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = local::LocalReady<Self::Given, X::Err>;

    actor_fields!(kind::Custom<Runner>);

    fn launch(
        self,
        context: AktorStartContext<local::AktorGroup<Clock>>,
        inputs: Args,
    ) -> AktorLaunch<local::AktorGroup<Clock>, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        super::driven::launch_custom(this, context, |kind| kind.0)
    }
}
