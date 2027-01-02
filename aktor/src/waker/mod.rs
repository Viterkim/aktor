mod impls;
#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    all(feature = "local", feature = "std")
))]
mod quiet;

#[cfg(any(aktor_shared_group, aktor_task))]
pub use impls::guarded_waker;
#[cfg(aktor_dedicated)]
pub use impls::same;
#[cfg(any(aktor_stopping, feature = "local"))]
pub use impls::wake_all;
#[cfg(any(aktor_threads, feature = "bevy"))]
pub use impls::wake_atomic;
#[cfg(any(
    aktor_threads,
    feature = "bevy",
    all(feature = "local", not(feature = "std"))
))]
pub use impls::wake_current;
#[cfg(aktor_works)]
pub use impls::with_panic_handler;
#[cfg(any(aktor_dedicated, feature = "local"))]
pub use impls::yield_once;
pub use impls::{aktor_yield, report_waker_panic};
#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    all(feature = "local", feature = "std")
))]
pub use quiet::Quiet;

#[cfg(any(aktor_cross_core, not(aktor_browser_threads)))]
use crate::lock::Lock;
use core::task::Waker;

#[cfg(feature = "std")]
pub type Payload = alloc::boxed::Box<dyn core::any::Any + Send>;
#[cfg(not(feature = "std"))]
pub type Payload = ();

// Never store a plain `Waker`. Even dropping one can run user code and panic.
#[derive(Debug, Default)]
pub struct StoredWaker(Option<Waker>);

#[cfg(aktor_works)]
type PanicHandler = alloc::rc::Rc<dyn Fn(Payload)>;

#[cfg(aktor_works)]
std::thread_local! {
    static PANIC_HANDLER: core::cell::RefCell<Option<PanicHandler>> = const { core::cell::RefCell::new(None) };
}

#[cfg(any(aktor_cross_core, not(aktor_browser_threads)))]
pub struct Waiter {
    waker: Lock<StoredWaker>,
}
