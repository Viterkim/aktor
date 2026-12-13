use super::*;
use crate::worker::{AktorWorkerRequest, WorkerRequestCast, WorkerRequestSend};
use core::time::Duration;

impl<S, I, O: 'static, Role> SendRequest for AktorWorkerRequest<S, I, O, Role> {
    type Send = WorkerRequestSend<S, I, O, Role>;

    fn send(self) -> Self::Send {
        self.send()
    }
}
impl<S, I, O: 'static, Role> TimeoutRequest for AktorWorkerRequest<S, I, O, Role> {
    type Timed = crate::AktorTimeout<Self>;

    fn timeout(self, duration: Duration) -> Self::Timed {
        self.timeout(duration)
    }
}
impl<S, I, Role> CastRequest for AktorWorkerRequest<S, I, (), Role> {
    type Output = ();
    type Cast = WorkerRequestCast<S, I, Role>;

    fn cast(self) -> Self::Cast {
        self.cast()
    }
}
