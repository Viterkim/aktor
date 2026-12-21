use alloc::string::String;
use core::convert::Infallible;
use er::*;

#[cfg(any(aktor_dedicated, feature = "bevy", aktor_browser_threads))]
pub struct AktorCleanupFailure {
    pub(crate) report: String,
    pub(crate) dropped: Result<(), Vec<String>>,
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
}

er_lib_callback! {
    #[diagnostic::on_unimplemented(
        message = "`{Self}` can't go in an aktor report",
        label = "expected an `Error`, a `Box<dyn Error>`, an `ErResult` or a `(YourError, String)`"
    )]
    pub trait AktorAppError;
}

#[diagnostic::on_unimplemented(
    message = "a function you give to aktor can't return `{Self}`",
    label = "return `()`, or `Ok(value)` from a `Result`",
    note = "when returning a start, await it first: `app.start(actor, ()).await`",
    note = "when nothing in it can fail, return `Result<{Self}, Infallible>`"
)]
pub trait AktorJobOutput<Form> {
    type Value;
    type Err;

    fn into_job(self) -> Result<Self::Value, (Self::Err, String)>;
}
impl AktorJobOutput<()> for () {
    type Value = ();
    type Err = Infallible;

    fn into_job(self) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
impl AktorJobOutput<()> for Infallible {
    type Value = ();
    type Err = Infallible;

    fn into_job(self) -> Result<(), (Infallible, String)> {
        match self {}
    }
}
impl<T, Form, X: AktorAppError<Form>> AktorJobOutput<Form> for Result<T, X> {
    type Value = T;
    type Err = X::Err;

    fn into_job(self) -> Result<T, (X::Err, String)> {
        AktorAppError::er_split(self)
    }
}
