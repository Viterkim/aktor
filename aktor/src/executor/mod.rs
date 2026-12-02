#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
pub(crate) mod shared;

mod impls;

#[cfg(not(target_family = "wasm"))]
pub use impls::sleep_until;
pub use impls::{DriverError, block_on};
#[cfg(test)]
pub use impls::{FAIL_SPAWN, FAIL_SPAWN_AFTER, check_spawn};

pub(crate) enum Driver {
    #[cfg(feature = "tokio")]
    Tokio(tokio::runtime::Runtime),
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    Std,
}

#[derive(Clone)]
pub(crate) enum Spawner {
    #[cfg(feature = "tokio")]
    Tokio(tokio::runtime::Handle),
    #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
    Std,
}
