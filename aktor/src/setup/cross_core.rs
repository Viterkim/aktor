use super::*;
use crate::AktorFailureInput;
use crate::setup::arguments::LocalStart;
use crate::{cross_core, local::hooks::CallHooks};

use kind::EmbassyCrossCore;

struct NotifyGroupStopped<S>(cross_core::WeakHandle<S>);
impl<S> Drop for NotifyGroupStopped<S> {
    fn drop(&mut self) {
        self.0.group_stopped();
    }
}

fn cleanup_failure<E>(
    kill: &crate::local::AktorKillSwitch<crate::local::clock::Embassy>,
    name: &str,
    error: E,
    report: String,
) -> ErTree<cross_core::RunErr> {
    let source =
        |phase| crate::AktorFailureSource::actor((), name, AktorExecution::EmbassyCrossCore, phase);
    let primary = kill.fail(AktorFailureInput::from_tree(
        source(crate::AktorPhase::End).er_save("cleanup", report.clone()),
    ));

    #[cfg(feature = "std")]
    if let Some(panic) = crate::panic::drop_error(error) {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            source(crate::AktorPhase::Drop),
            panic
        )));
    }
    #[cfg(not(feature = "std"))]
    drop(error);

    er_new!(
        cross_core::RunErr::new(primary),
        crate::AktorCleanupError.er_save("cleanup", report)
    )
}

impl<S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, EmbassyCrossCore, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<EmbassyCrossCore as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyCrossCore as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: Send + Sync + 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = crate::embassy::AktorGroup;
    type Error = E;
    type Handles = cross_core::Handle<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S: 'static, Args: 'static, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, EmbassyCrossCore, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<EmbassyCrossCore as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyCrossCore as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + 'static,
    X: Into<(E, String)> + 'static,
    E: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Error: Send + Sync + 'static,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        &self.name
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        pending.clone()
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((handle, ()))
    }

    fn begin(
        &self,
        _: GroupCreation,
        group: &mut crate::embassy::AktorGroup,
    ) -> ErResult<(), AktorStartReason> {
        group.spawn_driver(self.kind.spawn.clone())
    }

    fn closed(
        _: GroupCreation,
        _name: &str,
        group: &crate::embassy::AktorGroup,
    ) -> <Self as Member>::Handles {
        let (handle, owner) = cross_core::closed_channel(
            group.killswitch().actor_id(),
            #[cfg(aktor_host_producer)]
            group.producer(),
        );
        drop(owner);
        handle
    }

    fn launch(
        self,
        mut context: AktorStartContext<crate::embassy::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<Self> {
        let id = context.group.killswitch().actor_id();
        let setup = pair_start!(
            self,
            inputs,
            context,
            local_call,
            crate::setup::impls::pair_start,
            EM
        );

        let capacity = setup.capacity;
        let start = setup.start;
        let end = setup.end;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
        } = setup.hooks;

        let channel = cross_core::channel(
            capacity,
            #[cfg(aktor_host_producer)]
            context.group.producer(),
        )
        .er(|| {
            LaunchError::new(AktorStartReason::InvalidSetup(
                AktorSetupError::InvalidCapacity(capacity),
            ))
        });
        let (handle, mut owner) = channel?;

        let handle = context.cross_core_member(handle);
        owner.hooks = CallHooks {
            before_each,
            after_each,
            intervals: Vec::new(),
        };
        owner.set_intervals(intervals);
        owner.manage(setup.name.clone(), context.group.killswitch());

        let (sent, initialized) = super::ready::channel();
        let kill = context.group.killswitch();
        let ready = super::ready::startup(
            move || kill.is_startup_aborted(),
            move |result| sent.send(result),
        );
        let ending = context.group.killswitch();
        let startup_kill = context.group.killswitch();
        let startup_name = setup.name.clone();
        let owner_name = setup.name.clone();
        let control = handle.control();
        let shutdown = control.clone();
        let cancel = control;
        let completion = handle.completion();
        let finished = handle.completion();

        let watching = NotifyGroupStopped(handle.downgrade());
        let kept = handle.clone();
        let stopping = context.group.killswitch();

        let registered = context
            .group
            .register_observed_owner(
                setup.name,
                AktorExecution::EmbassyCrossCore,
                Box::new(move || {
                    shutdown.shutdown();
                }),
                Some(Box::new(move || {
                    cancel.cancel_calls();
                })),
                Box::new(move || completion.owner_status()),
                Box::pin(async move {
                    // The group owns the actor, its handle lives as long as the actor runs.
                    let _kept = kept;
                    let watching = watching;
                    let mut running = core::pin::pin!(async move {
                        owner
                            .run_prepared(
                                async move || match start().await {
                                    Ok(state) => {
                                        ready.send(Ok(()));
                                        Ok(state)
                                    }
                                    Err(error) => {
                                        let mut failure = LaunchError::init(error);
                                        let message = failure.er_snapshot();
                                        let primary = startup_kill.startup_error(
                                            startup_name,
                                            AktorExecution::EmbassyCrossCore,
                                            message.clone(),
                                        );
                                        failure.top.failure_id = Some(primary);
                                        ready.send(Err(failure));

                                        Err(cross_core::RunErr::new(primary)
                                            .er_save("startup", message))
                                    }
                                },
                                async |state| {
                                    let result = ending.end_within(end.run_typed(state)).await?;
                                    Some(result.map_err(|(error, report)| {
                                        cleanup_failure(&ending, &owner_name, error, report)
                                    }))
                                },
                            )
                            .await
                            .inspect(|()| finished.succeed())
                            .err()
                            .filter(|(id, _)| id.is_none())
                            .map(|(_, error)| crate::AktorFailureInput {
                                source: crate::AktorFailureSource::Actor {
                                    id: (),
                                    name: owner_name,
                                    kind: AktorExecution::EmbassyCrossCore,
                                    phase: crate::AktorPhase::Runner,
                                },
                                cause: crate::types::Recorded::CrossCore(error),
                            })
                    });

                    // Wake the owner even if its queue already closed.
                    // An actor that ends closes its group too, so `run` hears about it either way.
                    let mut watch = core::pin::pin!(async {
                        stopping.wait_stopping().await;
                        watching.0.group_stopped();
                        core::future::pending::<core::convert::Infallible>().await
                    });

                    core::future::poll_fn(|cx| {
                        if let core::task::Poll::Ready(never) = watch.as_mut().poll(cx) {
                            match never {}
                        }
                        running.as_mut().poll(cx)
                    })
                    .await
                }),
            )
            .er_with(|error| LaunchError::new(error.start_reason()));
        registered?;

        let waiting = handle.clone();
        let kill = context.group.killswitch();
        let ready: crate::message::LocalFuture<'static, _> = Box::pin(async move {
            if let Some(result) = initialized.await {
                return result;
            }

            if let Some(failure) = kill.driver_loss() {
                return Err(failure);
            }

            if let Err(failure) = waiting.observe_ready().await {
                let reason = if kill.is_stopping() {
                    AktorStartReason::Stopping
                } else {
                    AktorStartReason::Init
                };
                return Err(er_new!(LaunchError::new(reason), failure));
            }

            Ok(())
        });

        Ok((handle, ready, alloc::vec![id]))
    }
}
