mod impls;

use crate::setup::{
    AktorGroupMember, AktorLaunch, AktorMode, InvalidMember, StartFailure, closures::EachHook, kind,
};
use crate::setup::{Member, arguments::CallStart, group::Launch};
use crate::start_context::GroupCreation;
use crate::{
    AktorConfigured, AktorFailureSource, AktorGroup, AktorJobOutput, AktorKillSwitch, AktorPhase,
    AktorReady, AktorStart, AktorStartReason, start_context::AktorStartContext,
};
use core::future::Future;
use er::*;
use tokio::sync::oneshot;

pub struct Unread<R> {
    value: Option<R>,
    kill: AktorKillSwitch,
    source: AktorFailureSource<()>,
}

pub fn opened<H, R, E: 'static>(
    (handle, receipt): (H, Option<oneshot::Receiver<Unread<R>>>),
) -> Result<(H, R), StartFailure<E>> {
    let gone = || crate::setup::LaunchError::new(AktorStartReason::OwnerGone);
    let mut receipt = receipt.er(gone)?;
    let mut unread = receipt.try_recv().er(gone)?;

    Ok((handle, unread.value.take().er(gone)?))
}

macro_rules! initializer {
    ($kind:ident, $handle:ident, $end:path $(, $send:ident)?) => {
        impl<S, Args: Send + 'static, Init, Opening, IE, X, R, End, EM, Before, After> Member for
            AktorConfigured<S, super::OpenedInit<Init, Args>, kind::$kind, End, (EM, IE), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: CallStart<Args, Future = Opening> + Send + 'static,
            Opening: Future<Output = Result<AktorReady<S, R>, X>> + 'static $(+ $send)?,
            R: Send + 'static,
            IE: Send + 'static,
            X: Into<(IE, String)> + 'static $(+ $send)?,
            End: $end + Send + 'static,
            EM: 'static,
            Before: EachHook<<kind::$kind as AktorMode>::Each<S>>,
            After: EachHook<<kind::$kind as AktorMode>::Each<S>>,
        {
            type Inputs = Args;

            type Dependency = Self::Handles;
            type Membership = AktorGroupMember;
            type Group = AktorGroup;
            type Handles = crate::$handle<S>;
            type Pending = (Self::Handles, Option<oneshot::Receiver<Unread<R>>>);
            type Opened = R;
            type Error = IE;
        }

        impl<S, Args: Send + 'static, Init, Opening, IE, X, R, End, EM, Before, After> Launch for
            AktorConfigured<S, super::OpenedInit<Init, Args>, kind::$kind, End, (EM, IE), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: CallStart<Args, Future = Opening> + Send + 'static,
            Opening: Future<Output = Result<AktorReady<S, R>, X>> + 'static $(+ $send)?,
            R: Send + 'static,
            IE: Send + 'static,
            X: Into<(IE, String)> + 'static $(+ $send)?,
            End: $end + Send + 'static,
            EM: 'static,
            Before: EachHook<<kind::$kind as AktorMode>::Each<S>>,
            After: EachHook<<kind::$kind as AktorMode>::Each<S>>,
        {
            actor_fields!(driver);

            fn dependency(_: GroupCreation, pending: &<Self as Member>::Pending) -> <Self as Member>::Dependency {
                pending.0.clone()
            }

            fn opened(_: GroupCreation, pending: <Self as Member>::Pending) -> crate::setup::group::OpenResult<Self> {
                opened(pending)
            }

            fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> <Self as Member>::Pending {
                (crate::$handle::closed_handle(name, group.killswitch()), None)
            }

            fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<Self> {
                let (opened, receipt) = oneshot::channel();
                let kill = context.group.killswitch();
                let source = AktorFailureSource::actor(
                    (), self.name.clone(), <kind::$kind as AktorMode>::EXECUTION, AktorPhase::Drop,
                );

                let setup = AktorConfigured::<_, _, _, _, (EM, IE), _, _> {
                    name: self.name,
                    kind: self.kind,
                    start: AktorStart::Try(move || async move {
                        let AktorReady { state, ready } = self.start.0.call(inputs).await.into_job()?;

                        let _ = opened.send(Unread { value: Some(ready), kill, source });
                        Ok::<_, (IE, String)>(state)
                    }),
                    end: self.end,
                    hooks: self.hooks,
                    capacity: self.capacity,
                };
                let (handle, ready, owners) = Launch::launch(setup, context, ())?;
                Ok(((handle, Some(receipt)), ready, owners))
            }
        }
    };
}
#[cfg(feature = "tokio")]
initializer!(
    TokioThread,
    Aktor,
    crate::setup::closures::AktorEndCall<S, EM, Error: 'static>
);
#[cfg(feature = "std_thread")]
initializer!(
    StdThread,
    Aktor,
    crate::setup::closures::AktorEndCall<S, EM, Error: 'static>
);
#[cfg(feature = "tokio")]
initializer!(
    TokioTask,
    AktorTask,
    crate::setup::closures::AktorSendEnd<S, EM>,
    Send
);
