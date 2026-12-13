use super::*;
use crate::{
    AktorTimeout,
    message::{AktorRequest, RequestCast, RequestSend},
};
use core::time::Duration;

impl<S: 'static, O> SendRequest for AktorRequest<S, O> {
    type Send = RequestSend<S, O>;

    fn send(self) -> Self::Send {
        self.send()
    }
}
impl<S: 'static, O> TimeoutRequest for AktorRequest<S, O> {
    type Timed = AktorTimeout<Self>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.timeout(duration)
    }
}
impl<S: 'static> CastRequest for AktorRequest<S, ()> {
    type Output = ();
    type Cast = RequestCast<S>;

    fn cast(self) -> Self::Cast {
        self.cast()
    }
}
