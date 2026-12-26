use er::*;

#[cfg_attr(feature = "transport", derive(pakke::Pak))]
#[derive(Clone, Copy, Er, PartialEq, Eq)]
pub enum AktorDeliveryOutcome {
    NeverRan,
    /// The answer got lost, so we can't tell whether it ran.
    MayHaveRun,
}
