use super::*;
use crate::setup::arguments::CallStart;
use crate::{AktorTask, task};
use kind::TokioTask;

impl<S, Args: 'static + Send, Start, Fut, End, EM: 'static, SM, X, Before, After>
    Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, TokioTask, End, (EM, SM), Before, After>
where
    Before: crate::setup::closures::EachHook<<TokioTask as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<TokioTask as crate::setup::AktorMode>::Each<S>>,
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + InitShape<X::Err> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: AktorAppError<SM> + Send + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    type Inputs = Args;
    type Given = AktorTask<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::SharedReady<Self::Given, X::Err>;

    actor_fields!(TokioTask);

    fn launch(
        self,
        mut context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, call, EM, SM);

        let (handle, started) = task::start_sync(this, &mut context.group)?;
        Ok(task::ready(handle, started, context.group))
    }
}
