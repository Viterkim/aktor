use alloc::string::String;
use core::convert::Infallible;
use er::*;

#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
#[derive(Debug)]
pub struct AktorCleanupFailure {
    pub(crate) report: String,
    pub(crate) only_stops: bool,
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
    label = "return `()` or a `Result`, and async code goes in `aktor_thread_async` or `aktor_task`",
    note = "when returning a start, await it first: `app.start(actor, ()).await`",
    note = "when nothing in it can fail, return `AktorDone(value)`, a `Result` goes without it"
)]
pub trait AktorOutput<Form> {
    type Value;
    type Err;

    #[doc(hidden)]
    fn into_answer(self) -> Result<Self::Value, (Self::Err, String)>;

    #[doc(hidden)]
    fn tree(&self) -> Option<crate::quit::Tree> {
        None
    }
}
#[diagnostic::do_not_recommend]
impl AktorOutput<()> for () {
    type Value = ();
    type Err = Infallible;

    fn into_answer(self) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
#[diagnostic::do_not_recommend]
impl AktorOutput<()> for Infallible {
    type Value = ();
    type Err = Infallible;

    fn into_answer(self) -> Result<(), (Infallible, String)> {
        match self {}
    }
}
#[cfg(any(aktor_shared_group, feature = "local"))]
#[derive(Debug)]
pub struct ReturnedErr<E> {
    pub error: E,
    pub report: String,
    pub only_stops: bool,
}
#[cfg(any(aktor_shared_group, feature = "local"))]
pub fn returned<Form, O: AktorOutput<Form>>(output: O) -> Result<O::Value, ReturnedErr<O::Err>> {
    let tree = output.tree();

    output.into_answer().map_err(|(error, report)| ReturnedErr {
        only_stops: crate::quit::only_stops_in(tree, &report),
        error,
        report,
    })
}

/// Return `AktorDone(value)` from an infallible job, thread, task or the `start` of an app or runner. Return
/// `()` and `Result` directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AktorDone<T>(pub T);
#[diagnostic::do_not_recommend]
impl<T: AktorDoneTakesNoResult<Kind>, Kind> AktorOutput<(Kind,)> for AktorDone<T> {
    type Value = T;
    type Err = Infallible;

    fn into_answer(self) -> Result<T, (Infallible, String)> {
        Ok(self.0)
    }
}

#[derive(Debug)]
pub struct AnyValue;
#[derive(Debug)]
pub struct IsResult;

// Ambiguous on purpose so rustc rejects `AktorDone(Result)` and prints the trait name.
pub trait AktorDoneTakesNoResult<Kind> {}
impl<T> AktorDoneTakesNoResult<AnyValue> for T {}
impl<T, E> AktorDoneTakesNoResult<IsResult> for Result<T, E> {}

impl<T, Form, X: AktorUserError<Form, Err: 'static> + 'static> AktorOutput<Form> for Result<T, X> {
    type Value = T;
    type Err = X::Err;

    fn tree(&self) -> Option<crate::quit::Tree> {
        crate::quit::Tree::of::<X::Err>(self.as_ref().err()?)
    }

    fn into_answer(self) -> Result<T, (X::Err, String)> {
        AktorUserError::user_split(self)
    }
}
