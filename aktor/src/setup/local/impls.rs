use super::super::*;
use super::Completion;
use crate::AktorFailureInput;
use crate::panic::panic_texts;
use crate::setup::intervals::{LocalInterval, LocalIntervals};
use crate::{
    AktorStuck, OwnerOutcome,
    group::shutdown::{contain_drop, drop_panic},
    local::{self, AktorLocal, hooks::CallHooks},
    message::LocalFuture,
    operation::AktorOperation,
    setup::closures::AktorEndCall,
};
use core::ops::AsyncFnOnce;
use er::*;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use tokio::sync::oneshot;

#[derive(Er)]
enum LocalOwnerErr {
    ObserverGone,
}
impl Completion {
    fn publish(&mut self, outcome: OwnerOutcome) {
        if let Some(completed) = self.completed.take() {
            let _ = completed.send(outcome);
        }
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        if self.completed.is_some() {
            self.publish(OwnerOutcome {
                retirement: crate::OwnerExit::Terminated,
                init: crate::InitState::Unknown,
                ran_past_grace: false,
            });
        }
    }
}

type LocalReady<E> = oneshot::Receiver<Result<(), StartFailure<E>>>;
type LocalLaunch<S, E> = Result<(AktorLocal<S>, LocalReady<E>), StartFailure<E>>;

pub fn launch_local<S, Start, Kind, End, CM, E>(
    setup: crate::setup::Prepared<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<crate::AktorGroup>,
    spawn: impl Fn(LocalFuture<'static, ()>),
    sleep: fn(Duration) -> LocalFuture<'static, ()>,
) -> LocalLaunch<S, E>
where
    S: 'static,
    Kind: crate::setup::kind::AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation),
            Interval<S> = dyn AktorIntervalLogic<S>,
        >,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: AktorEndCall<S, CM> + 'static,
    End::Err: 'static,
{
    let AktorConfigured {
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
    let (handle, mut owner) = local::channel::<S>(capacity).er(|| {
        LaunchError::new(AktorStartReason::InvalidSetup(
            crate::AktorSetupError::InvalidCapacity(capacity),
        ))
    })?;

    owner.hooks = CallHooks {
        before_each,
        after_each,
        intervals: retained,
    };

    #[cfg(aktor_browser_local)]
    {
        owner.page = true;
    }

    let kill = context.group.killswitch();

    let handle = handle.manage_on(name.clone(), Kind::EXECUTION, kill.clone());

    let control = handle.downgrade();
    let (closing, closed) = oneshot::channel();
    let (forcing, forced) = oneshot::channel();
    let mut forcing = Some(forcing);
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
                #[cfg(aktor_browser_threads)]
                release_parent: None,
            },
            Box::new(move || {
                let _ = closing.send(());
            }),
            Box::new(move |_| {
                if let Some(forcing) = forcing.take() {
                    let _ = forcing.send(());
                }
            }),
            None,
            Box::pin(async move {
                outcome.await.unwrap_or_else(|error| {
                    observer.retirement_publisher_lost();
                    observer.fail(AktorFailureInput::from_tree(er_new!(
                        crate::AktorFailureSource::Actor {
                            id: (),
                            name: label.clone(),
                            kind: Kind::EXECUTION,
                            phase: crate::AktorPhase::Join,
                        },
                        error.er(LocalOwnerErr::observer_gone)
                    )));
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
                let _ = sent.send(result);
            }
        },
    );
    let startup_kill = kill.clone();
    let polling = kill.clone();
    let startup_name = completion.name.clone();

    let mailbox = handle.clone();
    spawn(Box::pin(async move {
        let _mailbox = mailbox;
        let retained = _mailbox.owner_completion();
        let driver = Box::pin(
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
                local::serve,
            ))
            .catch_unwind(),
        );
        let mut driver = Box::pin(polling.polled(driver));

        let mut report = OwnerOutcome {
            retirement: crate::OwnerExit::StillRunning,
            init: crate::InitState::Unknown,
            ran_past_grace: false,
        };

        let source =
            |phase| crate::AktorFailureSource::actor((), &completion.name, Kind::EXECUTION, phase);
        let dropped = || source(crate::AktorPhase::Drop);

        let mut closed = closed.fuse();
        let mut forced = forced.fuse();
        let result = loop {
            tokio::select! {
                biased;
                Ok(()) = &mut forced => {
                    control.cancel_calls();
                    break (&mut driver).now_or_never();
                },
                Ok(()) = &mut closed => control.shutdown(),
                result = &mut driver => break Some(result),
            }
        };

        if let Some(Err(payload)) = result {
            if !payload.is::<local::panic::Reported>() {
                completion.kill.fail(AktorFailureInput::from_tree(er_new!(
                    source(crate::AktorPhase::Runner),
                    panic_texts(&payload)
                )));
            }
            drop_panic(payload, &completion.kill, dropped());
        }

        report.ran_past_grace = retained.ran_past_grace();
        report.retirement = if retained.cleanup_completed() {
            crate::OwnerExit::Released
        } else {
            crate::OwnerExit::Terminated
        };
        report.init = retained.init();
        contain_drop(driver, &completion.kill, dropped());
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
                    error.cause.without_data().er_save("owner", report)
                ),
                Ok(()) => er_new!(
                    LaunchError::new(AktorStartReason::Stopping),
                    LocalSetupErr::Stopped
                ),
            };
            let _ = sent.send(Err(failure));
        }

        completion.publish(report);
    }));

    for interval in intervals {
        spawn(schedule(interval, handle.downgrade(), sleep));
    }

    Ok((handle, initialized))
}

pub fn readiness<S: 'static, E: 'static>(
    handle: AktorLocal<S>,
    mut initialized: LocalReady<E>,
    completion: impl Future<Output = crate::AktorShutdownReport> + 'static,
) -> local::LocalReady<AktorLocal<S>, E> {
    Box::pin(async move {
        let mut completion = core::pin::pin!(completion);
        let stopped = || LaunchError::new(AktorStartReason::Stopping);
        let started = tokio::select! {
            biased;
            result = &mut initialized => result.er(stopped)?,
            _ = &mut completion => initialized.try_recv().er(stopped)?,
        };

        started.map(|()| handle)
    })
}

fn schedule<S: 'static>(
    interval: LocalInterval<S>,
    handle: local::WeakHandle<S>,
    sleep: fn(Duration) -> LocalFuture<'static, ()>,
) -> LocalFuture<'static, ()> {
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
                _ = sleep(interval.every) => {},
            }

            let Some(strong) = handle.upgrade() else {
                break;
            };

            tokio::select! {
                biased;
                _ = strong.wait_closing() => break,
                admitted = interval.tick(&strong) => {
                    if !admitted { break; }
                },
            }
        }
    })
}
