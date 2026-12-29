use crate::local;
use crate::setup::{AktorLocalDefinition, AktorLocalTryDefinition, starting::AktorNeedList};

pub type AktorGroup = local::AktorGroup<local::clock::Embassy>;

pub type AktorMainStarting = local::AktorMainStarting<local::clock::Embassy>;

/// Return a sensor or other Embassy actor setup from a helper.
#[diagnostic::on_unimplemented(
    message = "this isn't a start of `{Given}` that can't fail",
    note = "for `Try`, return `impl embassy::AktorTryDefinition<{Given}, StartError, {Needs}>` instead",
    note = "`Opened` and `TryOpened` give `(handle, ready)`, put that tuple where `{Given}` is"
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
