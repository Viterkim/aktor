#[cfg(feature = "std_thread")]
pub(crate) mod shared;

mod impls;

#[cfg(test)]
pub use impls::{FAIL_SPAWN, FAIL_SPAWN_AFTER, check_spawn};
pub use impls::{block_on, sleep_until};

pub(crate) enum Driver {
    #[cfg(feature = "tokio")]
    Tokio(tokio::runtime::Runtime),
    #[cfg(feature = "std_thread")]
    Std,
}

#[derive(Clone)]
pub(crate) enum Spawner {
    #[cfg(feature = "tokio")]
    Tokio(tokio::runtime::Handle),
    #[cfg(feature = "std_thread")]
    Std,
}
