use crate::setup::{
    AktorGroupMember, AktorLaunch, AktorMode, InvalidMember, StartFailure, closures::EachHook, kind,
};
use crate::setup::{Member, group::Launch};
use crate::start_context::GroupCreation;
use crate::{
    AktorGroup, AktorJobOutput, AktorNew, AktorStart, AktorStartReason,
    start_context::AktorStartContext,
};
use core::future::Future;
use er::*;
use tokio::sync::oneshot;

/// No receipt means the member never launched. Its owner is as gone as one that dropped the
/// value, so both say `OwnerGone`.
pub fn opened<H, R, E: 'static>(
    (handle, receipt): (H, Option<oneshot::Receiver<R>>),
) -> Result<(H, R), StartFailure<E>> {
    let gone = || crate::setup::LaunchError::new(AktorStartReason::OwnerGone);
    let mut receipt = receipt.er(gone)?;
    let value = receipt.try_recv().er(gone)?;

    Ok((handle, value))
}

macro_rules! initializer {
    ($kind:ident, $handle:ident, $begin:ident, $tokio:literal, $end:path, $closed:expr $(, $send:ident)?) => {
        impl<S, Args: Send + 'static, Init, Opening, IE, X, R, End, EM, Before, After> Member for
            AktorNew<S, super::OpenedInit<Init, Args>, kind::$kind, End, (EM, IE), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: FnOnce(Args) -> Opening + Send + 'static,
            Opening: Future<Output = Result<(S, R), X>> + 'static $(+ $send)?,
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
            type Pending = (Self::Handles, Option<oneshot::Receiver<R>>);
            type Opened = R;
            type Error = IE;
        }

        impl<S, Args: Send + 'static, Init, Opening, IE, X, R, End, EM, Before, After> Launch for
            AktorNew<S, super::OpenedInit<Init, Args>, kind::$kind, End, (EM, IE), Before, After>
        where
            S: 'static $(+ $send)?,
            Init: FnOnce(Args) -> Opening + Send + 'static,
            Opening: Future<Output = Result<(S, R), X>> + 'static $(+ $send)?,
            R: Send + 'static,
            IE: Send + 'static,
            X: Into<(IE, String)> + 'static $(+ $send)?,
            End: $end + Send + 'static,
            EM: 'static,
            Before: EachHook<<kind::$kind as AktorMode>::Each<S>>,
            After: EachHook<<kind::$kind as AktorMode>::Each<S>>,
        {
            fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
                crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
            }

            fn actor_name(&self, _: GroupCreation) -> &str {
                &self.name
            }

            fn needs_tokio_group(&self, _: GroupCreation) -> bool {
                $tokio
            }

            fn dependency(_: GroupCreation, pending: &<Self as Member>::Pending) -> <Self as Member>::Dependency {
                pending.0.clone()
            }

            fn opened(_: GroupCreation, pending: <Self as Member>::Pending) -> crate::setup::group::OpenResult<Self> {
                opened(pending)
            }

            fn begin(&self, _: GroupCreation, group: &mut AktorGroup) -> ErResult<(), AktorStartReason> {
                group.$begin().er_with(|error| error.start_reason())
            }

            fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> <Self as Member>::Pending {
                (($closed)(group, name), None)
            }

            fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<Self> {
                let (opened, receipt) = oneshot::channel();
                let setup = AktorNew::<_, _, _, _, (EM, IE), _, _> {
                    name: self.name,
                    kind: self.kind,
                    start: AktorStart::Try(move || async move {
                        let (state, value) = (self.start.0)(inputs).await.into_job()?;
                        // Dropping a pending start gives up its opened value.
                        let _ = opened.send(value);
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
    TokioThread, Aktor, start, true,
    crate::setup::closures::AktorEndCall<S, EM, Error: Send + Sync + 'static>,
    |g: &AktorGroup, name| crate::Aktor::closed_handle(name, g.killswitch())
);
#[cfg(feature = "std_thread")]
initializer!(
    StdThread, Aktor, start_standard, false,
    crate::setup::closures::AktorEndCall<S, EM, Error: Send + Sync + 'static>,
    |g: &AktorGroup, name| crate::Aktor::closed_handle(name, g.killswitch())
);
#[cfg(feature = "tokio")]
initializer!(
    TokioTask, AktorTask, start, true,
    crate::setup::closures::AktorSendEnd<S, EM>,
    |g: &AktorGroup, name| crate::AktorTask::closed_handle(name, g.killswitch()),
    Send
);
