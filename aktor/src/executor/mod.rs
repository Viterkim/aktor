#[cfg(aktor_std_thread)]
pub(crate) mod shared;

mod impls;

#[cfg(all(aktor_tokio, panic = "unwind"))]
pub use impls::sleep_or;
pub use impls::{
    BuildRuntimeErr, aktor_block_for, aktor_block_on, in_async_code, poll_job, poll_set,
    sleep_until,
};
#[cfg(test)]
pub use impls::{FAIL_SPAWN, check_spawn};

pub(crate) enum Driver {
    #[cfg(aktor_tokio)]
    Tokio(tokio::runtime::Runtime),
    #[cfg(aktor_tokio)]
    On(tokio::runtime::Handle),
    #[cfg(aktor_std_thread)]
    Std,
}

#[derive(Clone)]
pub(crate) enum Spawner {
    #[cfg(aktor_tokio)]
    Tokio(tokio::runtime::Handle),
    #[cfg(aktor_std_thread)]
    Std,
}
