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

/// The runner stopped before you got a reply. The call may already have run.
#[derive(Clone, Copy, PartialEq, Eq, ErFormat)]
pub struct AktorRunnerEnded;
impl core::error::Error for AktorRunnerEnded {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(&crate::quit::AktorStop)
    }
}

/// A runner from [`aktor_runner`](crate::aktor_runner), alone or with the actor you started in it. Dropping the runner starts shutdown.
/// Await [`close_now`](Self::close_now) and check the result before reusing a device.
#[must_use = "`let _ =` starts runner shutdown immediately. Use a field or a `_name` binding"]
pub struct AktorRunner<T = ()> {
    lifetime: Lifetime,
    value: T,
}

/// One thread actor in a runner of its own, `AktorRunnerOf<Database>`. Pass the runner by value to
/// [`aktor_start`](crate::aktor_start) to get one.
#[cfg(aktor_threads)]
pub type AktorRunnerOf<S, Role = ()> = AktorRunner<AktorInRunner<crate::Aktor<S, Role>>>;

struct Lifetime {
    kill: AktorKillSwitch,
    at_drop: AktorAtDrop,
}

/// Calls through this handle can return [`AktorRunnerEnded`]. The handle won't keep the [`AktorRunner`] alive.
pub struct AktorInRunner<H> {
    pub(in crate::setup) handle: H,
}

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
