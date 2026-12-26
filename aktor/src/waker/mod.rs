mod impls;
#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    all(feature = "local", feature = "std")
))]
mod quiet;

pub use impls::at_hand;
#[cfg(aktor_works)]
pub use impls::heard_by;
#[cfg(any(aktor_shared_group, aktor_task))]
pub use impls::ours;
#[cfg(aktor_dedicated)]
pub use impls::same;
#[cfg(any(aktor_threads, feature = "bevy"))]
pub use impls::wake_atomic;
#[cfg(any(aktor_stopping, feature = "local"))]
pub use impls::{again, wake_all};
#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    all(feature = "local", feature = "std")
))]
pub use quiet::Quiet;

use crate::lock::Lock;
use core::task::Waker;

#[cfg(feature = "std")]
pub type Payload = alloc::boxed::Box<dyn core::any::Any + Send>;
#[cfg(not(feature = "std"))]
pub type Payload = ();

/// Waking or dropping somebody else's waker runs their code, and that can panic while we're in the middle of
/// something. Never keep a plain `Waker`, a panic in this one doesn't come out.
#[derive(Debug, Default)]
pub struct Theirs(Option<Waker>);

#[cfg(aktor_works)]
type Hears = alloc::rc::Rc<dyn Fn(Payload)>;

#[cfg(aktor_works)]
std::thread_local! {
    static HEARS: core::cell::RefCell<Option<Hears>> = const { core::cell::RefCell::new(None) };
}

pub struct Waiter {
    waker: Lock<Theirs>,
}
