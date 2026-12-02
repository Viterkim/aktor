use super::super::*;
use super::Completion;
use crate::panic::panic_tree;
use crate::setup::intervals::{LocalInterval, LocalIntervals};
use crate::{
    AktorStuck, OwnerOutcome,
    group::shutdown::contain_drop,
    local::{self, Handle, hooks::CallHooks},
    message::LocalFuture,
    operation::Operation,
    setup::closures::AktorEndCall,
};
use core::ops::AsyncFnOnce;
use er::*;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use tokio::sync::{oneshot, watch};

#[derive(Er)]
enum LocalOwnerErr {
    ObserverGone,
}
impl Completion {
    fn publish(&mut self, outcome: OwnerOutcome) {
        if let Some(completed) = self.completed.take() {
            // The group may have published at its shutdown deadline.
            let _ = completed.send(outcome);
        }
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        if self.completed.is_some() {
            // This sits in the same future as the state, the executor dropping one drops both.
            self.publish(OwnerOutcome {
                retirement: crate::OwnerExit::Terminated,
                init: crate::InitState::Unknown,
                ran_past_grace: false,
            });
        }
    }
}

pub fn closed_local_handle<S: 'static, Clock: 'static, End>(
    name: &str,
    group: &crate::AktorGroup,
    kind: crate::AktorExecution,
) -> Handle<S, (), Clock, End> {
    let (handle, owner) = local::closed_channel::<S, Clock, End>();
    let handle = handle.manage_on(name.into(), kind, group.killswitch());
    drop(owner);
    handle
}

type LocalReady<E> = oneshot::Receiver<Result<(), StartFailure<E>>>;
type LocalLaunch<S, Clock, E, End> =
    Result<(Handle<S, (), Clock, End>, LocalReady<E>), StartFailure<E>>;

pub fn launch_local<S, Start, Kind, Clock, End, CM, E>(
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<crate::AktorGroup>,
    spawn: impl Fn(LocalFuture<'static, ()>),
    sleep: fn(Duration) -> LocalFuture<'static, ()>,
) -> LocalLaunch<S, Clock, E, End::Error>
where
    S: 'static,
    Clock: 'static,
    Kind: crate::setup::kind::AktorMode<
            Each<S> = dyn FnMut(&mut S, Operation),
            Interval<S> = dyn AktorIntervalLogic<S>,
        >,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: AktorEndCall<S, CM> + 'static,
    End::Error: 'static,
{
    let AktorNew {
        name,
        kind: _,
        start,
        end,
        hooks,
        capacity,
    } = setup;
    let AktorHooks {
        intervals,
        before_each,
        after_each,
    } = hooks;

    let LocalIntervals {
        scheduled: intervals,
        retained,
    } = LocalIntervals::new(intervals);
    let (handle, mut owner) = local::channel::<S, End::Error, Clock>(capacity).er(|| {
        LaunchError::new(AktorStartReason::InvalidSetup(
            crate::AktorSetupError::InvalidCapacity(capacity),
        ))
    })?;

    owner.hooks = CallHooks {
        before_each,
        after_each,
        intervals: retained,
    };

    let kill = context.group.killswitch();

    let handle = handle.manage_on(name.clone(), Kind::EXECUTION, kill.clone());

    let control = handle.downgrade();
    let (closing, mut closed) = watch::channel(false);
    let (forcing, mut forced) = watch::channel(false);
    let (completed, outcome) = oneshot::channel();
    let label = name.clone();
    let observer = kill.clone();

    let registered = context
        .group
        .register_owner(
            crate::group::shutdown::OwnerRegistration {
                name: name.clone(),
                kind: Kind::EXECUTION,
                stuck: AktorStuck::Kill,
            },
            Box::new(move || {
                closing.send_replace(true);
            }),
            Box::new(move |_| {
                forcing.send_replace(true);
            }),
            None,
            Box::pin(async move {
                outcome.await.unwrap_or_else(|_| {
                    observer.retirement_publisher_lost();
                    observer.fail(
                        er_new!(
                            crate::AktorFailureSource::Actor {
                                id: (),
                                name: label.clone(),
                                kind: Kind::EXECUTION,
                                phase: crate::AktorPhase::Join,
                            },
                            er_new!(LocalOwnerErr::ObserverGone)
                        )
                        .into(),
                    );
                    OwnerOutcome {
                        retirement: crate::OwnerExit::StillRunning,
                        init: crate::InitState::Unknown,
                        ran_past_grace: false,
                    }
                })
            }),
        )
        .er_with(|error| LaunchError::new(error.start_reason()));
    registered?;

    let mut completion = Completion {
        name,
        kill: kill.clone(),
        completed: Some(completed),
    };

    let (sent, initialized) = oneshot::channel();
    let receipt = alloc::rc::Rc::new(core::cell::RefCell::new(Some(sent)));
    let publishing = receipt.clone();
    let checking = kill.clone();
    let ready = super::super::ready::startup(
        move || checking.is_startup_aborted(),
        move |result| {
            let sender = publishing.borrow_mut().take();
            if let Some(sent) = sender {
                // The caller may already have dropped the pending start.
                let _ = sent.send(result);
            }
        },
    );
    let startup_kill = kill.clone();
    let startup_name = completion.name.clone();

    let mailbox = handle.clone();
    spawn(Box::pin(async move {
        let _mailbox = mailbox;
        let retained = owner.completion();
        let mut driver = Box::pin(
            AssertUnwindSafe(owner.run_prepared(
                async move || {
                    let result = match start().await {
                        Ok(state) => Ok(state),
                        Err(error) => {
                            let mut failure = LaunchError::init(error);
                            let primary = startup_kill.startup_error(
                                startup_name,
                                Kind::EXECUTION,
                                failure.er_snapshot(),
                            );

                            failure.top.failure_id = Some(primary);
                            Err((failure, primary))
                        }
                    };

                    (result, ready)
                },
                async move |state| end.run_typed(state).await,
                async |runner| {
                    #[cfg(target_family = "wasm")]
                    {
                        local::serve_browser(runner).await
                    }
                    #[cfg(not(target_family = "wasm"))]
                    {
                        local::serve(runner).await
                    }
                },
            ))
            .catch_unwind(),
        );

        let mut report = OwnerOutcome {
            retirement: crate::OwnerExit::StillRunning,
            init: crate::InitState::Unknown,
            ran_past_grace: false,
        };

        let result = loop {
            tokio::select! {
                biased;
                result = &mut driver => {
                    break Some(result);
                },
                Ok(()) = closed.changed() => control.shutdown(),
                Ok(()) = forced.changed() => {
                    control.cancel_calls();
                    break (&mut driver).now_or_never();
                },
            }
        };
        if let Some(Err(payload)) = result {
            if !payload.is::<local::panic::Reported>() {
                completion.kill.fail(
                    er_new!(
                        crate::AktorFailureSource::Actor {
                            id: (),
                            name: completion.name.clone(),
                            kind: Kind::EXECUTION,
                            phase: crate::AktorPhase::Runner,
                        },
                        panic_tree(&payload)
                    )
                    .into(),
                );
            }
            contain_drop(
                payload,
                &completion.kill,
                crate::AktorFailureSource::Actor {
                    id: (),
                    name: completion.name.clone(),
                    kind: Kind::EXECUTION,
                    phase: crate::AktorPhase::Drop,
                },
            );
        }

        report.ran_past_grace = retained.ran_past_grace();
        report.retirement = if retained.cleanup_completed() {
            crate::OwnerExit::Released
        } else {
            crate::OwnerExit::Terminated
        };
        report.init = retained.init();
        contain_drop(
            driver,
            &completion.kill,
            crate::AktorFailureSource::Actor {
                id: (),
                name: completion.name.clone(),
                kind: Kind::EXECUTION,
                phase: crate::AktorPhase::Drop,
            },
        );
        drop(control);

        let sender = receipt.borrow_mut().take();
        if let Some(sent) = sender {
            let failure = match retained.observe().await {
                Err((error, report)) => er_new!(
                    LaunchError::new(
                        if matches!(*error.cause, crate::local::OwnerError::Cancelled) {
                            AktorStartReason::Stopping
                        } else {
                            AktorStartReason::Init
                        }
                    ),
                    error.without_data().er_save("owner", report)
                ),
                Ok(()) => er_new!(
                    LaunchError::new(AktorStartReason::Stopping),
                    LocalSetupErr::Stopped
                ),
            };
            // The startup failure is already in the group report.
            let _ = sent.send(Err(failure));
        }

        completion.publish(report);
    }));

    for interval in intervals {
        spawn(schedule(interval, handle.downgrade(), sleep));
    }

    Ok((handle, initialized))
}

pub async fn readiness<E: 'static>(
    mut initialized: LocalReady<E>,
    completion: impl Future<Output = crate::AktorShutdownReport>,
) -> Result<(), StartFailure<E>> {
    let stopped = || LaunchError::new(AktorStartReason::Stopping);
    tokio::select! {
        biased;
        result = &mut initialized => result.er(stopped)?,
        _ = completion => initialized.try_recv().er(stopped)?,
    }
}

fn schedule<S: 'static, Clock: 'static, End: 'static>(
    interval: LocalInterval<S>,
    handle: local::WeakHandle<S, (), Clock, End>,
    sleep: fn(Duration) -> LocalFuture<'static, ()>,
) -> LocalFuture<'static, ()> {
    let every = interval.every;
    let callback = interval.callback;

    Box::pin(async move {
        let Some(starting) = handle.upgrade() else {
            return;
        };
        tokio::select! {
            biased;
            _ = starting.wait_closing() => return,
            ready = starting.observe_ready() => if ready.is_err() { return },
        }
        drop(starting);

        loop {
            tokio::select! {
                biased;
                _ = handle.wait_closing() => break,
                _ = sleep(every) => {},
            }

            let Some(strong) = handle.upgrade() else {
                break;
            };
            let callback = callback.clone();
            let operation = Operation::INTERVAL;
            let request = local::Request::new(
                &strong,
                operation,
                async move |state: &mut S, ()| {
                    let Some(callback) = callback.upgrade() else {
                        return;
                    };
                    let work = callback.borrow_mut().take();

                    if let Some(mut work) = work {
                        work.run(state).await;
                        *callback.borrow_mut() = Some(work);
                    }
                },
                (),
            );

            tokio::select! {
                biased;
                _ = strong.wait_closing() => break,
                admitted = request.run_interval() => {
                    if !admitted { break; }
                },
            }
        }
    })
}
