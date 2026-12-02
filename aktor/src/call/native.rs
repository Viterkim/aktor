use super::*;
use crate::{
    AktorTimeout,
    message::{Request, RequestCast, RequestSend},
};
use core::time::Duration;

impl<S: 'static, O> SendRequest for Request<S, O> {
    type Send = RequestSend<S, O>;

    fn send(self) -> Self::Send {
        self.send()
    }
}
impl<S: 'static, O> TimeoutRequest for Request<S, O> {
    type Timed = AktorTimeout<Self>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.timeout(duration)
    }
}
impl<S: 'static> CastRequest for Request<S, ()> {
    type Output = ();
    type Cast = RequestCast<S>;

    fn cast(self) -> Self::Cast {
        self.cast()
    }
}
