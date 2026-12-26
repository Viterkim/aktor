use super::launch_local;
use crate::setup::arguments::LocalStart;
use crate::setup::{
    AktorUserError, InitShape,
    group::{Launch, Starting},
};
use crate::timeout::browser_sleep;
use crate::{
    AktorConfigured, AktorExecution, AktorSetupError, AktorStart,
    local::{
        AktorLocal,
        clock::{AktorGroupClock, Browser},
    },
    setup::{AktorLaunch, AktorStartContext, kind::BrowserLocal},
};

impl<S, Args: 'static, Start, End, EM: 'static, SM, X> Launch<crate::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, BrowserLocal, End, (EM, SM)>
where
    S: 'static,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorUserError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = AktorLocal<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = Starting<Self::Given, crate::local::LocalReady>;

    actor_fields!(BrowserLocal);

    fn launch(
        self,
        context: AktorStartContext<crate::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::AktorGroup, Self> {
        let this = pair_start!(self, inputs, local_call, EM, SM);

        launch_local(
            this.kind.stuck,
            this,
            context,
            wasm_bindgen_futures::spawn_local,
            (
                |duration| Box::pin(browser_sleep(duration)),
                Browser::wait_until,
            ),
        )
    }
}
