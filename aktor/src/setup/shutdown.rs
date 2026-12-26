use crate::AktorGroupError;
#[cfg(feature = "local")]
use crate::{AktorCloseOutput, AktorClosed};
#[cfg(aktor_shared_group)]
use crate::{AktorGroup, setup::starting::Told};
use er::*;

pub trait AktorShutdown<Cleanup, CleanupOutput, Mode> {
    fn on_shutdown(&self, cleanup: Cleanup) -> ErResult<(), AktorGroupError>;
}

#[cfg(aktor_shared_group)]
impl AktorShutdown<Told, (), ()> for AktorGroup {
    fn on_shutdown(&self, told: Told) -> ErResult<(), AktorGroupError> {
        match told {
            Told::Tells(on_close) => AktorGroup::on_shutdown(self, on_close),
            Told::ToApp => self.closes_to_app(),
        }
    }
}

#[cfg(feature = "local")]
impl<Clock, Cleanup, Output, Mode> AktorShutdown<Cleanup, Output, Mode>
    for crate::local::AktorGroup<Clock>
where
    Clock: crate::local::clock::AktorGroupClock,
    Cleanup: FnOnce(AktorClosed) -> Output + 'static,
    Output: AktorCloseOutput<Mode>,
    Output::Future: 'static,
{
    fn on_shutdown(&self, cleanup: Cleanup) -> ErResult<(), AktorGroupError> {
        crate::local::AktorGroup::on_shutdown(self, cleanup)
    }
}
