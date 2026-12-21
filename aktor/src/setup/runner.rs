macro_rules! runner_targets {
    ($implementation:ident) => {
        $implementation!(AktorRunnerHandle<H>);
        $implementation!(AktorRunner<AktorRunnerHandle<H>>);
        $implementation!(std::sync::Arc<AktorRunner<AktorRunnerHandle<H>>>);
        $implementation!(std::rc::Rc<AktorRunner<AktorRunnerHandle<H>>>);
    };
}

mod impls;
mod latest;
#[cfg(aktor_browser)]
pub use latest::AktorLatestResults;

use crate::AktorKillSwitch;
#[cfg(any(aktor_dedicated, aktor_browser_local))]
use crate::lock::{Mutex, lock};
#[cfg(any(aktor_dedicated, aktor_browser_local))]
use alloc::string::String;
use core::convert::Infallible;
#[cfg(aktor_browser_local)]
use core::{future::Future, pin::Pin};
use er::*;
#[cfg(any(aktor_dedicated, aktor_browser_local))]
use std::sync::Arc;

/// Returned on calls when the runner stopped before answering.
#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub struct AktorRunnerEnded;

#[derive(Er)]
pub enum AktorRunnerError<E = Infallible> {
    Application(#[er(fmt_skip)] E),
    Ended,
}

/// What your `start` returned and the runner it runs in. Dropping it starts shutdown, wait for it to close before reusing its resource.
#[must_use = "dropping it closes the runner"]
pub struct AktorRunner<T = ()> {
    lifetime: Lifetime,
    value: T,
}

/// A runner whose `start` returned one thread actor, `AktorRunnerOf<Database>`.
#[cfg(aktor_dedicated)]
pub type AktorRunnerOf<S, Role = ()> = AktorRunner<AktorRunnerHandle<crate::Aktor<S, Role>>>;

struct Lifetime {
    kill: AktorKillSwitch,
}

/// What a finite work gives you, its output comes when the runner closes.
#[cfg(any(aktor_dedicated, aktor_browser_local))]
pub struct AktorWorkHandle<T, E = Infallible> {
    kill: AktorKillSwitch,
    product: Product<T, E>,
}

#[cfg(any(aktor_dedicated, aktor_browser_local))]
type Product<T, E> = Arc<Mutex<Option<super::work::Slot<T, E>>>>;

#[cfg(any(aktor_dedicated, aktor_browser_local))]
struct Taken<T, E> {
    slot: Option<super::work::Slot<T, E>>,
    product: Product<T, E>,
}

#[cfg(aktor_dedicated)]
type Waiting<T> = super::AktorThreadFuture<T>;
#[cfg(aktor_browser_local)]
type Waiting<T> = Pin<Box<dyn Future<Output = T>>>;

#[cfg(any(aktor_dedicated, aktor_browser_local))]
type WorkResult<T, E> = Result<T, (AktorRunnerError<E>, String)>;

#[cfg(any(aktor_dedicated, aktor_browser_local))]
#[must_use]
pub struct AktorRunnerResult<T, E = Infallible> {
    future: super::Exclusive<Waiting<WorkResult<T, E>>>,
}

/// A call handle can outlive the [`AktorRunner`] that keeps it running.
pub struct AktorRunnerHandle<H> {
    pub(in crate::setup) handle: H,
}

pub trait AktorApp: crate::start_context::Application {}

#[doc(hidden)]
pub struct RunnerDispatch<H>(core::marker::PhantomData<H>);

trait Target<H> {
    fn target(&self) -> &H;
}

pub struct AktorRunnerRequest<R>(R);

pin_project_lite::pin_project! {
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct AktorRunnerAnswer<F> {
        #[pin]
        future: F,
    }
}
