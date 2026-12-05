use alloc::string::String;
use core::convert::Infallible;
#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    ),
    all(
        feature = "browser_local",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
use er::*;

#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    feature = "embassy_cross_core",
    all(
        feature = "wasm_threads",
        target_family = "wasm",
        target_feature = "atomics"
    )
))]
#[derive(Clone, Er)]
pub(crate) struct AktorCleanupError;

pub struct AktorCleanupFailure {
    #[cfg(any(
        aktor_dedicated,
        feature = "bevy",
        all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )
    ))]
    pub(crate) report: String,
    #[cfg(not(any(
        aktor_dedicated,
        feature = "bevy",
        all(
            feature = "wasm_threads",
            target_family = "wasm",
            target_feature = "atomics"
        )
    )))]
    pub(crate) _report: String,
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    pub(crate) drop_panic: Option<ErTree<crate::report::PanicErr>>,
}

pub struct AktorShutdownSync;
pub struct AktorShutdownAsync;

/// A shutdown callback may finish immediately or return a future.
pub trait AktorShutdownOutput<Mode> {
    type Future: core::future::Future<Output = ()>;

    fn into_shutdown(self) -> Self::Future;
}

#[cfg(any(
    aktor_dedicated,
    feature = "bevy",
    all(
        feature = "browser_local",
        target_family = "wasm",
        target_os = "unknown"
    )
))]
#[derive(Er)]
pub(crate) struct JobFailed {
    pub error_type: &'static str,
}

/// Output accepted by an actor job. Unit completes a job without a product.
pub trait AktorJobOutput<E> {
    type Value;

    fn into_job(self) -> Result<Self::Value, (E, String)>;
}
impl AktorJobOutput<Infallible> for () {
    type Value = ();

    fn into_job(self) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
impl<T, E, X: Into<(E, String)>> AktorJobOutput<E> for Result<T, X> {
    type Value = T;

    fn into_job(self) -> Result<T, (E, String)> {
        self.map_err(Into::into)
    }
}
