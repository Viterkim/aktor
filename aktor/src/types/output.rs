use alloc::string::String;
use core::convert::Infallible;
use er::*;

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Debug)]
pub struct AktorCleanupFailure {
    pub(crate) report: String,
    #[cfg(feature = "std")]
    pub(crate) dropped: Result<(), Vec<crate::report::Panicked>>,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Debug)]
pub struct AktorCloseSync;
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Debug)]
pub struct AktorCloseAsync;

#[cfg(any(aktor_shared_group, feature = "local"))]
pub trait AktorCloseOutput<Mode> {
    type Future: core::future::Future<Output = ()>;

    fn into_shutdown(self) -> Self::Future;
}

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Er)]
pub(crate) struct JobFailed {
    pub error_type: &'static str,
}

er_lib_callback! {
    #[diagnostic::on_unimplemented(
        message = "`{Self}` can't go in an aktor report",
        label = "expected an `Error`, a `Box<dyn Error>`, an `ErResult` or a `(YourError, String)`"
    )]
    pub trait AktorUserError;
}

#[diagnostic::on_unimplemented(
    message = "a function you give to aktor can't return `{Self}`",
    label = "return `()`, or `Ok(value)` from a `Result`",
    note = "when returning a start, await it first: `app.start(actor, ()).await`",
    note = "when nothing in it can fail, return `AktorDone(value)`, a `Result` goes without it"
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
/// A value from code that can't fail, for the body of a thread or a task, a job and the `start` of an app or runner.
///
/// Return a `Result` without this, it doesn't compile in here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AktorDone<T>(pub T);
impl<T: AktorDoneTakesNoResult<Kind>, Kind> AktorJobOutput<(Kind,)> for AktorDone<T> {
    type Value = T;
    type Err = Infallible;

    fn into_job(self) -> Result<T, (Infallible, String)> {
        Ok(self.0)
    }
}

#[derive(Debug)]
pub struct AnyValue;
#[derive(Debug)]
pub struct IsResult;

/// A `Result` fits both impls, so the compiler can't pick one and stops there. The name is what people read in that error.
pub trait AktorDoneTakesNoResult<Kind> {}
impl<T> AktorDoneTakesNoResult<AnyValue> for T {}
impl<T, E> AktorDoneTakesNoResult<IsResult> for Result<T, E> {}

impl<T, Form, X: AktorUserError<Form>> AktorJobOutput<Form> for Result<T, X> {
    type Value = T;
    type Err = X::Err;

    fn into_job(self) -> Result<T, (X::Err, String)> {
        AktorUserError::user_split(self)
    }
}
