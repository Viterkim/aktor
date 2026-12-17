use er::*;

#[derive(Clone, Copy, Er, PartialEq, Eq)]
pub(crate) enum AktorStateError {
    #[cfg(feature = "local")]
    NotStarted,
    ZeroCapacity,
    #[cfg(any(aktor_dedicated, feature = "bevy"))]
    CapacityTooLarge,
    #[cfg(feature = "local")]
    Closed,
}

pub(crate) type AktorStateResult<T> = Result<T, AktorStateError>;

pub fn consumed() -> ! {
    panic!("actor request output already consumed")
}
