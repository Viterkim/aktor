use super::ClientFailures;
use crate::{AktorDeliveryOutcome, AktorRefusal, AktorRemoteCause, WireFailure};
use aktor::frame::Payload;
use aktor::{
    message::LocalFuture,
    worker::{self, AktorRegistry, WorkerCause},
};
use er::*;
use std::collections::HashMap;

pub(super) type Run<S> =
    for<'a> fn(
        &'a AktorRegistry,
        &'a mut S,
        String,
        Payload<'static>,
    ) -> LocalFuture<'a, Result<Vec<u8>, (worker::DispatchErr, String)>>;

pub struct Service<S> {
    pub registry: AktorRegistry,
    pub operations: HashMap<String, &'static str>,
    pub run: Run<S>,
    pub caller: &'static core::panic::Location<'static>,
    #[cfg(test)]
    pub pending: std::sync::Arc<tokio::sync::Notify>,
    #[cfg(test)]
    pub cancelled: std::sync::Arc<tokio::sync::Notify>,
}

impl<S> core::ops::Deref for Service<S> {
    type Target = AktorRegistry;

    fn deref(&self) -> &AktorRegistry {
        &self.registry
    }
}

#[derive(Er)]
pub struct DispatchErr {
    pub outcome: AktorDeliveryOutcome,
    #[er(fmt_skip)]
    pub cause: AktorRemoteCause,
    pub refusal: Option<AktorRefusal>,
}
impl<S> Service<S> {
    pub async fn dispatch(
        &self,
        state: &mut S,
        name: String,
        input: Payload<'static>,
    ) -> ErResult<Vec<u8>, DispatchErr> {
        (self.run)(&self.registry, state, name, input)
            .await
            .er_with(|err| {
                let (outcome, refusal) = match err.cause {
                    WorkerCause::UnknownOperation(_) => (
                        AktorDeliveryOutcome::NeverRan,
                        Some(AktorRefusal::UnknownOperation),
                    ),
                    _ => (err.outcome, None),
                };
                let cause = match err.cause {
                    WorkerCause::Codec => AktorRemoteCause::Codec,
                    WorkerCause::Closed | WorkerCause::Full => AktorRemoteCause::Closed,
                    WorkerCause::Crashed => AktorRemoteCause::Crashed,
                    WorkerCause::UnknownOperation(_)
                    | WorkerCause::Setup
                    | WorkerCause::InvalidSetup(_)
                    | WorkerCause::Cleanup
                    | WorkerCause::WrongType { .. }
                    | WorkerCause::UnexpectedMessage { .. }
                    | WorkerCause::WrongCall { .. }
                    | WorkerCause::LostCall { .. }
                    | WorkerCause::NoInput { .. }
                    | WorkerCause::Version { .. }
                    | WorkerCause::Build { .. }
                    | WorkerCause::Transport => AktorRemoteCause::Protocol,
                };

                DispatchErr::new(outcome, cause, refusal)
            })
    }
}

pub fn answer(
    output: ErResult<Vec<u8>, DispatchErr>,
    errors: &ClientFailures,
) -> Result<Vec<u8>, WireFailure> {
    match output {
        Ok(bytes) => Ok(bytes),
        Err(error) => {
            let DispatchErr {
                outcome,
                cause,
                refusal,
            } = error.top;
            let owner_report = Some(error.er_report());
            errors.session(cause, error);

            Err(WireFailure {
                failure_id: None,
                outcome,
                cause,
                refusal,
                owner_report,
            })
        }
    }
}
