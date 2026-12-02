use super::*;
use crate::local::{Request, RequestCast, RequestSend};
#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "browser_local"
))]
use core::time::Duration;

impl<'a, S: 'static, O: 'static, Role, Clock, End> SendRequest
    for Request<'a, S, O, Role, Clock, End>
{
    type Send = RequestSend<'a, S, O, Role, Clock, End>;

    fn send(self) -> Self::Send {
        self.send()
    }
}
#[cfg(any(
    feature = "tokio",
    all(feature = "std_thread", not(target_family = "wasm")),
    feature = "embassy",
    feature = "browser_local"
))]
impl<'a, S: 'static, O: 'static, Role, Clock, End> TimeoutRequest
    for Request<'a, S, O, Role, Clock, End>
where
    Clock: crate::local::clock::AktorClock,
{
    type Timed = crate::AktorTimeout<Self>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.timeout(duration)
    }
}
impl<'a, S: 'static, Role, Clock, End> CastRequest for Request<'a, S, (), Role, Clock, End> {
    type Output = Result<(), (crate::delivery::AktorDeliveryError, alloc::string::String)>;
    type Cast = RequestCast<'a, S, Role, Clock, End>;

    fn cast(self) -> Self::Cast {
        self.cast()
    }
}
