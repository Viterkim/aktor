use crate::local;
use crate::setup::{AktorLocalDefinition, AktorLocalTryDefinition, starting::AktorNeedList};

pub type AktorGroup = local::AktorGroup<local::clock::Embassy>;

pub type AktorStarting = local::AktorStarting<local::clock::Embassy>;

/// An Embassy actor setup with an infallible start. Use as the return type of a setup helper.
#[diagnostic::on_unimplemented(
    message = "expected an infallible start returning `{Given}`",
    note = "for `Try`, return `impl embassy::AktorTryDefinition<{Given}, StartError, {Needs}>` instead",
    note = "for `Opened` and `TryOpened`, use the tuple `(handle, ready)` in place of `{Given}`"
)]
pub trait AktorDefinition<Given, Needs: AktorNeedList = ()>:
    AktorLocalDefinition<Given, AktorGroup, Needs>
{
}
#[diagnostic::do_not_recommend]
impl<T, Given, Needs: AktorNeedList> AktorDefinition<Given, Needs> for T where
    T: AktorLocalDefinition<Given, AktorGroup, Needs>
{
}

pub trait AktorTryDefinition<Given, E, Needs: AktorNeedList = ()>:
    AktorLocalTryDefinition<Given, E, AktorGroup, Needs>
{
}
impl<T, Given, E, Needs: AktorNeedList> AktorTryDefinition<Given, E, Needs> for T where
    T: AktorLocalTryDefinition<Given, E, AktorGroup, Needs>
{
}

pub type AktorEmbassy<S, Role = (), Member = crate::ActorId> = local::AktorLocal<S, Role, Member>;
pub type AktorEmbassyReply<O> = local::AktorLocalReply<O>;
