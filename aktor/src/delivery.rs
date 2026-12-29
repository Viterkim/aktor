use er::*;

#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Copy, Er, PartialEq, Eq)]
pub enum AktorDeliveryOutcome {
    NeverRan,
    /// The reply was lost. The call may already have run.
    MayHaveRun,
}
