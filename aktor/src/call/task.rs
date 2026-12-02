use super::*;
use crate::task::{AktorTaskCast, AktorTaskRequest, AktorTaskSend};
use core::time::Duration;

impl<S: 'static, O> SendRequest for AktorTaskRequest<S, O> {
    type Send = AktorTaskSend<S, O>;

    fn send(self) -> Self::Send {
        self.send()
    }
}
impl<S: 'static, O> TimeoutRequest for AktorTaskRequest<S, O> {
    type Timed = crate::AktorTimeout<Self>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.timeout(duration)
    }
}
impl<S: 'static> CastRequest for AktorTaskRequest<S, ()> {
    type Output = ();
    type Cast = AktorTaskCast<S>;

    fn cast(self) -> Self::Cast {
        self.cast()
    }
}
