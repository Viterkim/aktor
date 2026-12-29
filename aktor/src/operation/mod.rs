use alloc::string::String;
use core::{
    future::Future,
    marker::PhantomData,
    panic::Location,
    pin::Pin,
    task::{Context, Poll},
};

// The extra `&` on the second impl lets Rust try the first one before `Into<(E, String)>`.
// Otherwise it can't infer the error type for a bare Ok.
#[doc(hidden)]
pub trait CallResult<I, O>: Sized {
    fn aktor_hint(self) -> Option<I> {
        None
    }

    fn aktor_turn(self) -> fn(I) -> O;
}
impl<T> CallResult<T, T> for &PhantomData<fn(T) -> T> {
    fn aktor_turn(self) -> fn(T) -> T {
        |value| value
    }
}
impl<T, E, X: Into<(E, String)>> CallResult<Result<T, X>, Result<T, (E, String)>>
    for &&PhantomData<fn(Result<T, X>) -> Result<T, (E, String)>>
{
    fn aktor_turn(self) -> fn(Result<T, X>) -> Result<T, (E, String)> {
        |value| match value {
            Ok(value) => Ok(value),
            Err(error) => Err(error.into()),
        }
    }
}

pin_project_lite::pin_project! {
    #[doc(hidden)]
    #[derive(Debug)]
    pub struct Finished<F: Future, O> {
        #[pin]
        body: F,
        turn: fn(F::Output) -> O,
    }
}
impl<F: Future, O> Future for Finished<F, O> {
    type Output = O;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        let this = self.project();
        this.body.poll(cx).map(*this.turn)
    }
}

#[doc(hidden)]
pub fn finished<F: Future, O>(body: F, turn: fn(F::Output) -> O) -> Finished<F, O> {
    Finished { body, turn }
}

#[doc(hidden)]
#[inline(always)]
pub fn ran<O>(body: impl FnOnce() -> O) -> O {
    body()
}

#[derive(Clone, Copy, Debug)]
pub struct AktorOperation {
    pub name: &'static str,
    pub caller: &'static Location<'static>,
}

#[cfg(any(aktor_shared_group, feature = "local"))]
impl AktorOperation {
    pub(crate) const INTERVAL: Self = Self {
        name: "interval",
        caller: Location::caller(),
    };

    #[cfg(any(feature = "std", feature = "local", aktor_browser_workers))]
    pub(crate) fn is_interval(self) -> bool {
        self.caller == Self::INTERVAL.caller
    }

    #[cfg(any(feature = "std", feature = "local", aktor_browser_workers))]
    pub(crate) fn phase(self) -> crate::AktorPhase {
        if self.is_interval() {
            return crate::AktorPhase::Interval;
        }
        crate::AktorPhase::Call {
            name: self.name.into(),
            caller: Some(self.caller),
        }
    }
}

#[cfg(any(aktor_threads, feature = "bevy"))]
pub mod hooks;
#[cfg(any(aktor_threads, feature = "bevy", feature = "local"))]
pub mod turns;
