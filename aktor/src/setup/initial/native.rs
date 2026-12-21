mod impls;

use super::OpenedInit;
use crate::{
    AktorConfigured, AktorExecution, AktorFailureSource, AktorGroup, AktorKillSwitch, AktorPhase,
    AktorReady, AktorSetupError, AktorStart, AktorStartReason,
    setup::{
        AktorAppError, AktorLaunch, AktorMode, InitShape, LaunchError,
        arguments::CallStart,
        closures::EachHook,
        group::{Launch, SharedReady},
        kind,
    },
    start_context::AktorStartContext,
};
use core::future::Future;
use er::*;
use tokio::sync::oneshot;

pub struct Unread<R> {
    value: Option<R>,
    kill: AktorKillSwitch,
    source: AktorFailureSource<()>,
}

macro_rules! initializer {
    ($kind:ident, $handle:ident, $end:path $(, $send:ident)?) => {
        impl<S, Args: Send + 'static, Init, Opening, SM, X, R, End, EM, Before, After> Launch<AktorGroup> for
            AktorConfigured<S, OpenedInit<Init, Args>, kind::$kind, End, (EM, SM), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: CallStart<Args, Future = Opening> + InitShape<X::Err> + Send + 'static,
            Opening: Future<Output = Result<AktorReady<S, R>, X>> + 'static $(+ $send)?,
            R: Send + 'static,
            X: AktorAppError<SM> + 'static $(+ $send)?,
            X::Err: Send + 'static,
            End: $end + Send + 'static,
            EM: 'static,
            Before: EachHook<<kind::$kind as AktorMode>::Each<S>>,
            After: EachHook<<kind::$kind as AktorMode>::Each<S>>,
        {
            type Inputs = Args;
            type Given = (crate::$handle<S>, R);
            type Err = X::Err;
            type Shape = <Init as InitShape<X::Err>>::Shape;
            type Ready = SharedReady<Self::Given, X::Err>;

            actor_fields!(kind::$kind);

            fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<AktorGroup, Self> {
                let (opened, mut receipt) = oneshot::channel();
                let kill = context.group.killswitch();
                let source = AktorFailureSource::actor((), self.name.clone(), Self::KIND, AktorPhase::Drop);

                let setup = AktorConfigured::<_, _, _, _, (EM, SM), _, _> {
                    name: self.name,
                    kind: self.kind,
                    start: AktorStart::Try(move || async move {
                        let AktorReady { state, ready } = self.start.0.call(inputs).await?;

                        let _ = opened.send(Unread { value: Some(ready), kill, source });
                        Ok::<_, X>(state)
                    }),
                    end: self.end,
                    hooks: self.hooks,
                    capacity: self.capacity,
                };
                let started = Launch::launch(setup, context, ())?;

                Ok(Box::pin(async move {
                    let handle = started.await?;
                    let gone = || LaunchError::new(AktorStartReason::OwnerGone);
                    let mut unread: Unread<R> = receipt.try_recv().er(gone)?;

                    Ok((handle, unread.value.take().er(gone)?))
                }))
            }
        }
    };
}
#[cfg(feature = "tokio")]
initializer!(
    TokioThread,
    Aktor,
    crate::setup::closures::AktorEndCall<S, EM, Err: 'static>
);
#[cfg(feature = "std_thread")]
initializer!(
    StdThread,
    Aktor,
    crate::setup::closures::AktorEndCall<S, EM, Err: 'static>
);
#[cfg(feature = "tokio")]
initializer!(
    TokioTask,
    AktorTask,
    crate::setup::closures::AktorSendEnd<S, EM>,
    Send
);
