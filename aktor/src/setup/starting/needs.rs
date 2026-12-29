use super::*;
#[cfg(aktor_shared_group)]
use crate::setup::runner::AktorInRunner;
use crate::{ActorId, AktorOutput};
#[cfg(aktor_shared_group)]
use crate::{AktorFailureInput, AktorFailureSource};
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
pub struct ForeignHandle {
    handle: Option<String>,
    msg: &'static str,
}
#[cfg(aktor_shared_group)]
#[derive(Er)]
struct InsideErr;
#[cfg(aktor_shared_group)]
#[track_caller]
pub fn check_inside<H: AktorPlainHandle>(
    actor: &AktorInRunner<H>,
    group: &crate::AktorGroup,
) -> Result<(), AktorFailureInput> {
    let kill = group.killswitch();
    match foreign([actor.handle.home()], |id| kill.has_actor(id)) {
        Some(foreign) => {
            let wrong = er_new!(AktorFailureSource::GroupDriver, InsideErr.er_add(foreign));
            Err(AktorFailureInput::from_tree(wrong))
        }
        None => Ok(()),
    }
}

pub fn foreign(
    homes: impl IntoIterator<Item = (ActorId, Option<String>)>,
    is_ours: impl Fn(ActorId) -> bool,
) -> Option<ForeignHandle> {
    let (_, handle) = homes.into_iter().find(|(id, _)| !is_ours(*id))?;
    Some(ForeignHandle::new(
        handle,
        "it was started in another app or runner",
    ))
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
impl<H: AktorPlainHandle> AktorNeeds<InRunner, (H,)> for &AktorInRunner<H> {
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
            for ($(&AktorInRunner<$handle>,)+)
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
    (tuple $($handle:ident),+) => {
        started!(($($handle,)+), $($handle: AktorOutput<(), Value = $handle, Err = Infallible>),+);
    };
    ($handle:ty, $($bound:tt)*) => {
        #[diagnostic::do_not_recommend]
        impl<$($bound)*> AktorOutput<()> for $handle {
            type Value = Self;
            type Err = Infallible;

            fn into_answer(self) -> Result<Self, (Infallible, String)> {
                Ok(self)
            }
        }
    };
}

#[cfg(aktor_threads)]
handle!(crate::Aktor<S, R>, [S, R], |actor| actor.handle.inner.admission.home());
#[cfg(aktor_task)]
handle!(crate::AktorOnTask<S, R>, [S, R], |actor| actor.home());
#[cfg(feature = "local")]
handle!(local::AktorLocal<S, R>, [S, R], |actor| actor.home());
#[cfg(aktor_cross_core)]
handle!(crate::AktorCrossCore<S, R>, [S, R], |actor| (actor.actor_id(), None));
#[cfg(all(feature = "testing", aktor_threads))]
handle!(crate::testing::Mock<S, R>, [S, R], |mock| mock.home());
#[cfg(aktor_browser_workers)]
handle!(crate::AktorWebWorker<S, R>, [S: crate::AktorWebWorkerContract, R], |worker| worker.home());

impl<H: AktorPlainHandle, Ready> AktorMainGiven for (H, Ready) {}
started!((H, Ready), H: AktorPlainHandle, Ready);
started!(tuple A, B, C);
started!(tuple A, B, C, D);
started!(tuple A, B, C, D, E);
started!(tuple A, B, C, D, E, F);
started!(tuple A, B, C, D, E, F, J);

#[cfg(aktor_shared_group)]
macro_rules! runner {
    ($handle:ty, $($bound:tt)*) => {
        impl<$($bound)*> AktorRunnerGiven for $handle {
            type Safe = AktorInRunner<Self>;

            fn safe(self) -> Self::Safe {
                AktorInRunner { handle: self }
            }
        }
    };
}
#[cfg(aktor_threads)]
runner!(crate::Aktor<S, R>, S, R);
#[cfg(aktor_tokio)]
runner!(crate::AktorOnTask<S, R>, S, R);
#[cfg(aktor_browser_local)]
runner!(local::AktorLocal<S, R>, S, R);
#[cfg(all(feature = "testing", aktor_threads))]
runner!(crate::testing::Mock<S, R>, S, R);
#[cfg(aktor_browser_workers)]
runner!(crate::AktorWebWorker<S, R>, S: crate::AktorWebWorkerContract, R);

#[cfg(aktor_shared_group)]
started!(AktorInRunner<H>, H);
#[cfg(aktor_shared_group)]
started!((AktorInRunner<H>, Ready), H, Ready);
#[cfg(aktor_works)]
started!(crate::AktorWorkHandle,);
#[cfg(aktor_works)]
started!(crate::AktorWork<T, E>, T, E);
#[cfg(aktor_works)]
started!(crate::AktorAnswer<T, E>, T, E);

#[cfg(aktor_shared_group)]
impl<H: AktorRunnerGiven<Safe = AktorInRunner<H>>, Ready> AktorRunnerGiven for (H, Ready) {
    type Safe = (AktorInRunner<H>, Ready);

    fn safe(self) -> Self::Safe {
        (self.0.safe(), self.1)
    }
}
