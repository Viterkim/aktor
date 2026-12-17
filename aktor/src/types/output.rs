use alloc::string::String;
use core::convert::Infallible;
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
    pub(crate) dropped: ErResult<(), crate::report::PanicErr>,
}

pub struct AktorShutdownSync;
pub struct AktorShutdownAsync;

pub trait AktorShutdownOutput<Mode> {
    type Future: core::future::Future<Output = ()>;

    fn into_shutdown(self) -> Self::Future;
}

#[cfg(any(aktor_dedicated, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub(crate) struct JobFailed {
    pub error_type: &'static str,
    pub spawned_at: &'static core::panic::Location<'static>,
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't go in an aktor report",
    label = "expected an `Error + 'static` or a conversion into `(YourError, String)`"
)]
pub trait AktorAppError<Form> {
    type Error;

    fn into_report(self) -> (Self::Error, String);
}
impl<E, X: Into<(E, String)>> AktorAppError<(E,)> for X {
    type Error = E;

    fn into_report(self) -> (E, String) {
        self.into()
    }
}
impl<E: core::error::Error + 'static> AktorAppError<()> for E {
    type Error = E;

    fn into_report(self) -> (E, String) {
        let report = self.er_report();
        (self, report)
    }
}

#[diagnostic::on_unimplemented(
    message = "aktor can't run work that returns `{Self}`",
    label = "return `()`, or `Ok(value)` from a `Result`"
)]
pub trait AktorJobOutput<Form> {
    type Value;
    type Error;

    fn into_job(self) -> Result<Self::Value, (Self::Error, String)>;
}
impl AktorJobOutput<()> for () {
    type Value = ();
    type Error = Infallible;

    fn into_job(self) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
impl<T, Form, X: AktorAppError<Form>> AktorJobOutput<Form> for Result<T, X> {
    type Value = T;
    type Error = X::Error;

    fn into_job(self) -> Result<T, (X::Error, String)> {
        match self {
            Ok(value) => Ok(value),
            Err(error) => Err(error.into_report()),
        }
    }
}
