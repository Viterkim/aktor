macro_rules! runner_targets {
    ($implementation:ident) => {
        $implementation!(AktorInRunner<H>);
        $implementation!(AktorRunner<AktorInRunner<H>>);
        $implementation!(std::sync::Arc<AktorRunner<AktorInRunner<H>>>);
        $implementation!(std::rc::Rc<AktorRunner<AktorInRunner<H>>>);
    };
}

mod impls;
mod latest;
#[cfg(aktor_browser)]
pub use latest::AktorBrowserLatestResults;

use super::AktorAtDrop;
use crate::AktorKillSwitch;
use er::*;

/// Returned on calls when the runner closed before answering.
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub struct AktorRunnerEnded;

/// What your `start` returned and the runner it runs in. Dropping it closes it, so await [`close_now`](Self::close_now)
/// before you use its resource again.
#[must_use = "it closes when you drop it, and `let _ =` drops it right here. Keep it in a field or a `_name`"]
pub struct AktorRunner<T = ()> {
    lifetime: Lifetime,
    value: T,
}

/// A runner whose `start` returned one thread actor, `AktorRunnerOf<Database>`.
#[cfg(aktor_threads)]
pub type AktorRunnerOf<S, Role = ()> = AktorRunner<AktorInRunner<crate::Aktor<S, Role>>>;

struct Lifetime {
    kill: AktorKillSwitch,
    at_drop: AktorAtDrop,
}

/// The handle of an actor in a runner, its calls can say [`AktorRunnerEnded`]. It doesn't keep the actor running, the
/// [`AktorRunner`] does.
pub struct AktorInRunner<H> {
    pub(in crate::setup) handle: H,
}

#[diagnostic::on_unimplemented(
    message = "this needs the app or a main actor handle",
    label = "pass the app or one of its main actors here"
)]
pub trait AktorApp: crate::start_context::Application {}

#[doc(hidden)]
#[derive(Debug)]
pub struct RunnerDispatch<H>(core::marker::PhantomData<H>);

trait Target<H> {
    fn target(&self) -> &H;
}

#[derive(Debug)]
pub struct AktorRunnerRequest<R>(R);

pin_project_lite::pin_project! {
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct AktorRunnerAnswer<F> {
        #[pin]
        future: F,
        ended: bool,
    }
}
