use crate::{
    AktorWebWorkerStart::{Opened, Ready, Try, TryOpened},
    types::worker_start::Start,
};
#[cfg(aktor_browser)]
use crate::{
    setup::{CanFail, CannotFail},
    types::worker_start::StartedWorker,
};
use core::convert::Infallible;
use pakke::Pak;

impl Start for Ready {
    type Ready = ();
    type Error = Infallible;
    #[cfg(aktor_browser)]
    type Shape = CannotFail;
    #[cfg(aktor_browser)]
    type Given<W: StartedWorker> = W;

    const KIND: &'static str = "Ready";

    #[cfg(aktor_browser)]
    fn give<W: StartedWorker>(worker: W, (): ()) -> W {
        worker
    }
}
impl<E: Pak + 'static> Start for Try<E> {
    type Ready = ();
    type Error = E;
    #[cfg(aktor_browser)]
    type Shape = CanFail;
    #[cfg(aktor_browser)]
    type Given<W: StartedWorker> = W;

    const KIND: &'static str = "Try";

    #[cfg(aktor_browser)]
    fn give<W: StartedWorker>(worker: W, (): ()) -> W {
        worker
    }
}
impl<R: Pak + 'static> Start for Opened<R> {
    type Ready = R;
    type Error = Infallible;
    #[cfg(aktor_browser)]
    type Shape = CannotFail;
    #[cfg(aktor_browser)]
    type Given<W: StartedWorker> = (W, R);

    const KIND: &'static str = "Opened";

    #[cfg(aktor_browser)]
    fn give<W: StartedWorker>(worker: W, ready: R) -> Self::Given<W> {
        (worker, ready)
    }
}
impl<R: Pak + 'static, E: Pak + 'static> Start for TryOpened<R, E> {
    type Ready = R;
    type Error = E;
    #[cfg(aktor_browser)]
    type Shape = CanFail;
    #[cfg(aktor_browser)]
    type Given<W: StartedWorker> = (W, R);

    const KIND: &'static str = "TryOpened";

    #[cfg(aktor_browser)]
    fn give<W: StartedWorker>(worker: W, ready: R) -> Self::Given<W> {
        (worker, ready)
    }
}
