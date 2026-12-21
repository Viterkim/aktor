use super::*;
#[cfg(aktor_shared_group)]
use crate::setup::runner::AktorRunnerHandle;
use crate::{
    ActorId, AktorJobOutput,
    setup::{AktorStartReason, GroupCreation, LaunchError, StartFailure, group::AktorSetupGroup},
};
use er::*;

#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't an actor's handle",
    label = "expected a handle you got from `start`"
)]
pub trait AktorPlainHandle: Clone {
    fn home(&self) -> (ActorId, Option<String>);
}

#[diagnostic::on_unimplemented(
    message = "the second argument doesn't match what this actor takes",
    label = "the actor takes `{Args}`, this is `{Self}`",
    note = "hand over the actors it needs in the same order: `()`, `&a` or `(&a, &b)`",
    note = "they have to be started in this same function. A main handle or any other value can be moved into the actor's closure instead"
)]
pub trait AktorNeeds<Place, Args> {
    fn homes(&self) -> impl IntoIterator<Item = (ActorId, Option<String>)>;
    fn hand_over(self) -> Args;
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't something an actor can need",
    label = "expected `()`, one handle or a tuple of two or more"
)]
pub trait AktorNeedList {
    type Args;
}
impl AktorNeedList for () {
    type Args = ();
}
impl<H: AktorPlainHandle> AktorNeedList for H {
    type Args = (H,);
}

#[derive(Er)]
struct ForeignHandle {
    handle: Option<String>,
    msg: &'static str,
}
#[track_caller]
pub fn check<G: AktorSetupGroup, Place, Args, E: 'static>(
    needs: &impl AktorNeeds<Place, Args>,
    group: &G,
    source: crate::AktorFailureSource<()>,
) -> Result<(), StartFailure<E>> {
    let kill = group.killswitch(GroupCreation);

    for (id, handle) in needs.homes() {
        if G::has_actor(&kill, id) {
            continue;
        }

        let error = ForeignHandle::new(handle, "it was started in another app or runner");
        let failure = crate::AktorFailureInput::from_tree(error.er(|| source));
        let mut start = LaunchError::new(AktorStartReason::SpawnFailed);
        start.failure_id = Some(G::fail_startup(&kill, failure));
        er_bail!(start);
    }

    Ok(())
}

impl<Place> AktorNeeds<Place, ()> for () {
    fn homes(&self) -> impl IntoIterator<Item = (ActorId, Option<String>)> {
        None
    }

    fn hand_over(self) {}
}

impl<H: AktorPlainHandle> AktorNeeds<InMain, (H,)> for &H {
    fn homes(&self) -> impl IntoIterator<Item = (ActorId, Option<String>)> {
        Some(self.home())
    }

    fn hand_over(self) -> (H,) {
        (self.clone(),)
    }
}

#[cfg(aktor_shared_group)]
impl<H: AktorPlainHandle> AktorNeeds<InRunner, (H,)> for &AktorRunnerHandle<H> {
    fn homes(&self) -> impl IntoIterator<Item = (ActorId, Option<String>)> {
        Some(self.handle.home())
    }

    fn hand_over(self) -> (H,) {
        (self.handle.clone(),)
    }
}

macro_rules! needs {
    ($($handle:ident $index:tt),+) => {
        impl<$($handle: AktorPlainHandle),+> AktorNeedList for ($($handle,)+) {
            type Args = Self;
        }

        #[diagnostic::do_not_recommend]
        impl<$($handle: AktorPlainHandle),+> AktorNeeds<InMain, ($($handle,)+)> for ($(&$handle,)+) {
            fn homes(&self) -> impl IntoIterator<Item = (ActorId, Option<String>)> {
                [$(self.$index.home()),+]
            }

            fn hand_over(self) -> ($($handle,)+) {
                ($(self.$index.clone(),)+)
            }
        }

        #[cfg(aktor_shared_group)]
        #[diagnostic::do_not_recommend]
        impl<$($handle: AktorPlainHandle),+> AktorNeeds<InRunner, ($($handle,)+)>
            for ($(&AktorRunnerHandle<$handle>,)+)
        {
            fn homes(&self) -> impl IntoIterator<Item = (ActorId, Option<String>)> {
                [$(self.$index.handle.home()),+]
            }

            fn hand_over(self) -> ($($handle,)+) {
                ($(self.$index.handle.clone(),)+)
            }
        }
    };
}
needs!(A 0, B 1);
needs!(A 0, B 1, C 2);
needs!(A 0, B 1, C 2, D 3);
needs!(A 0, B 1, C 2, D 3, E 4);
needs!(A 0, B 1, C 2, D 3, E 4, F 5);
needs!(A 0, B 1, C 2, D 3, E 4, F 5, J 6);

macro_rules! handle {
    ($handle:ty, [$($bound:tt)*], |$this:ident| $home:expr) => {
        impl<$($bound)*> AktorPlainHandle for $handle {
            fn home(&self) -> (ActorId, Option<String>) {
                let $this = self;
                $home
            }
        }
        impl<$($bound)*> AktorMainGiven for $handle {}
        started!($handle, $($bound)*);
    };
}

macro_rules! started {
    ($handle:ty, $($bound:tt)*) => {
        impl<$($bound)*> AktorJobOutput<()> for $handle {
            type Value = Self;
            type Err = Infallible;

            fn into_job(self) -> Result<Self, (Infallible, String)> {
                Ok(self)
            }
        }
    };
}

#[cfg(aktor_dedicated)]
handle!(crate::Aktor<S, R>, [S, R], |actor| actor.handle.inner.admission.home());
#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
handle!(crate::AktorTask<S, R>, [S, R], |actor| actor.home());
#[cfg(feature = "local")]
handle!(local::AktorLocal<S, R>, [S, R], |actor| actor.home());
#[cfg(aktor_cross_core)]
handle!(crate::AktorCrossCore<S, R>, [S, R], |actor| (actor.actor_id(), None));
#[cfg(all(feature = "testing", aktor_dedicated))]
handle!(crate::testing::Mock<S, R>, [S, R], |mock| mock.home());
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
handle!(crate::AktorWorker<C>, [C: crate::AktorWorkerContract], |worker| worker.home());

impl<H: AktorMainGiven, Ready> AktorMainGiven for (H, Ready) {}
started!((H, Ready), H: AktorPlainHandle, Ready);

#[cfg(aktor_shared_group)]
macro_rules! runner {
    ($handle:ty, $($bound:tt)*) => {
        impl<$($bound)*> AktorRunnerGiven for $handle {
            type Safe = AktorRunnerHandle<Self>;

            fn safe(self) -> Self::Safe {
                AktorRunnerHandle { handle: self }
            }
        }
    };
}
#[cfg(aktor_dedicated)]
runner!(crate::Aktor<S, R>, S, R);
#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
runner!(crate::AktorTask<S, R>, S, R);
#[cfg(aktor_browser_local)]
runner!(local::AktorLocal<S, R>, S, R);
#[cfg(all(feature = "testing", aktor_dedicated))]
runner!(crate::testing::Mock<S, R>, S, R);
#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
runner!(crate::AktorWorker<C>, C: crate::AktorWorkerContract);

#[cfg(aktor_shared_group)]
started!(AktorRunnerHandle<H>, H);
#[cfg(aktor_shared_group)]
started!((AktorRunnerHandle<H>, Ready), H, Ready);
#[cfg(any(aktor_dedicated, aktor_browser_local))]
started!(crate::AktorWorkHandle<T, E>, T, E);

#[cfg(aktor_shared_group)]
impl<H: AktorRunnerGiven, Ready> AktorRunnerGiven for (H, Ready) {
    type Safe = (H::Safe, Ready);

    fn safe(self) -> Self::Safe {
        (self.0.safe(), self.1)
    }
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
impl<T, E> AktorRunnerGiven for crate::AktorWorkHandle<T, E> {
    type Safe = Self;

    fn safe(self) -> Self {
        self
    }
}
