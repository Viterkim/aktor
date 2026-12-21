use crate::local;
pub use crate::local::{AktorLocalLatestResults, AktorLocalLatestSender, AktorShutdownReport};
use crate::setup::AktorNeedList;

pub type AktorGroup = local::AktorGroup<local::clock::Embassy>;

pub type AktorMainStarting = local::AktorMainStarting<local::clock::Embassy>;

/// Return a sensor or other Embassy actor setup from a helper.
pub trait AktorDefinition<Given, Needs: AktorNeedList = ()>:
    local::AktorDefinition<Given, AktorGroup, Needs>
{
}
impl<T, Given, Needs: AktorNeedList> AktorDefinition<Given, Needs> for T where
    T: local::AktorDefinition<Given, AktorGroup, Needs>
{
}

pub trait AktorTryDefinition<Given, E, Needs: AktorNeedList = ()>:
    local::AktorTryDefinition<Given, AktorGroup, E, Needs>
{
}
impl<T, Given, E, Needs: AktorNeedList> AktorTryDefinition<Given, E, Needs> for T where
    T: local::AktorTryDefinition<Given, AktorGroup, E, Needs>
{
}

pub type AktorEmbassy<S, Role = (), Member = crate::ActorId> = local::AktorLocal<S, Role, Member>;
pub type AktorEmbassyRequest<'a, S, O, Role = ()> = local::AktorLocalRequest<'a, S, O, Role>;
pub type AktorEmbassyReply<O> = local::AktorLocalReply<O>;
