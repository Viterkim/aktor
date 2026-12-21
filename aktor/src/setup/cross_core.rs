use super::*;
use crate::setup::arguments::LocalStart;
use crate::{AktorFailureInput, below};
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
    if let Err(panic) = crate::panic::drop_error(error) {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            source(crate::AktorPhase::Drop),
            panic
        )));
    }
    #[cfg(not(feature = "std"))]
    drop(error);

    cross_core::RunErr::new(primary).er_save("cleanup", report)
}

impl<S: 'static, Args: 'static, Start, End, EM: 'static, SM, X, Before, After>
    Launch<crate::embassy::AktorGroup>
    for AktorConfigured<S, AktorStart<Start, Args>, EmbassyCrossCore, End, (EM, SM), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<EmbassyCrossCore as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<EmbassyCrossCore as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + InitShape<X::Err> + 'static,
    X: AktorAppError<SM> + 'static,
    X::Err: 'static,
    End: crate::setup::closures::AktorEndCall<S, EM> + 'static,
    End::Err: 'static,
{
    type Inputs = Args;
    type Given = cross_core::AktorCrossCore<S>;
    type Err = X::Err;
    type Shape = <Start as InitShape<X::Err>>::Shape;
    type Ready = crate::local::LocalReady<Self::Given, X::Err>;

    actor_fields!(EmbassyCrossCore);

    fn launch(
        self,
        mut context: AktorStartContext<crate::embassy::AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<crate::embassy::AktorGroup, Self> {
        let setup = pair_start!(self, inputs, local_call, EM, SM);

        let capacity = setup.capacity;
        let start = setup.start;
        let end = setup.end;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
        } = setup.hooks;

        let (handle, mut owner) = cross_core::channel(
            capacity,
            #[cfg(aktor_host_producer)]
            context.group.producer(),
        )
        .er(|| {
            LaunchError::new(AktorStartReason::InvalidSetup(
                AktorSetupError::InvalidCapacity(capacity),
            ))
        })?;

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
                    // Without this extra handle the queue would close when the user dropped their last handle.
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
                                async |state, wait| {
                                    let end = wait.track(end.run_typed(state));
                                    let result = ending.end_within(end).await?;
                                    Some(match result {
                                        Ok(()) => Ok(()),
                                        Err((error, report)) => Err(cleanup_failure(
                                            &ending,
                                            &owner_name,
                                            error,
                                            report,
                                        )),
                                    })
                                },
                            )
                            .await
                            .inspect(|()| finished.succeed())
                            .err()
                            .filter(|(id, _)| id.is_none())
                            .map(|(_, error)| {
                                let source = crate::AktorFailureSource::Actor {
                                    id: (),
                                    name: owner_name,
                                    kind: AktorExecution::EmbassyCrossCore,
                                    phase: crate::AktorPhase::Runner,
                                };
                                AktorFailureInput::from_tree(below(source, &error))
                            })
                    });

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

        let waiting = handle;
        let kill = context.group.killswitch();

        Ok(Box::pin(async move {
            if let Some(result) = initialized.await {
                return result.map(|()| waiting);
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

            Ok(waiting)
        }))
    }
}
