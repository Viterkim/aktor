use super::*;
use crate::setup::arguments::CallStart;
use crate::{AktorOnTask, task};
use kind::TokioTask;

impl<S, Args: 'static + Send, Start, Fut, End, EM: 'static, SM, X> Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, TokioTask, End, (EM, SM)>
where
    S: Send + 'static,
    Start: CallStart<Args, Future = Fut> + InitShape<X::Err> + Send + 'static,
    Fut: Future<Output = Result<S, X>> + Send + 'static,
    X: AktorUserError<SM> + Send + 'static,
    X::Err: Send + 'static,
    End: crate::setup::closures::AktorSendEnd<S, EM>,
{
    type Inputs = Args;
    type Given = AktorOnTask<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = group::Starting<Self::Given, group::SharedReady>;

    actor_fields!(TokioTask);

    fn launch(
        self,
        context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, call, EM, SM);

        task::start(this, context.group)
    }
}
