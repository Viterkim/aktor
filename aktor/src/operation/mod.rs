use alloc::string::String;
use core::{marker::PhantomData, panic::Location};

// We use autoref so the identity impl matches before Into<(E, String)> and Rust can infer the error type for a bare Ok.
#[doc(hidden)]
pub trait CallResult<I, O>: Sized {
    fn output_hint(self) -> Option<I> {
        None
    }

    fn finish(self, value: I) -> O;
}
impl<T> CallResult<T, T> for &PhantomData<fn(T) -> T> {
    fn finish(self, value: T) -> T {
        value
    }
}
impl<T, E, X: Into<(E, String)>> CallResult<Result<T, X>, Result<T, (E, String)>>
    for &&PhantomData<fn(Result<T, X>) -> Result<T, (E, String)>>
{
    fn finish(self, value: Result<T, X>) -> Result<T, (E, String)> {
        match value {
            Ok(value) => Ok(value),
            Err(error) => Err(error.into()),
        }
    }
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

    #[cfg(any(
        feature = "std",
        all(feature = "wasm_browser_workers", target_family = "wasm")
    ))]
    pub(crate) fn phase(self) -> crate::AktorPhase {
        use alloc::string::ToString;
        if self.caller == Self::INTERVAL.caller {
            return crate::AktorPhase::Interval;
        }
        crate::AktorPhase::Call {
            name: self.name.into(),
            caller: Some(self.caller.to_string().into()),
        }
    }
}

pub mod hooks;
