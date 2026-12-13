use super::*;
use crate::AktorFailureInput;
use crate::setup::arguments::LocalStart;
use crate::{
    AktorGroup, AktorGroupError, AktorStuck, OwnerExit, OwnerOutcome, cross_core,
    local::hooks::CallHooks,
    threads::{self, Thread},
};
use alloc::rc::Rc;
use core::cell::RefCell;
use kind::BrowserThread;
use tokio::sync::oneshot;
use wasm_bindgen::{JsValue, closure::Closure};

#[derive(Er)]
enum BrowserThreadErr {
    Open(crate::js::JsData),
    Exited(crate::js::JsData),
    Destroy(crate::js::JsData),
}
impl<S: 'static, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorConfigured<S, AktorStart<Start, Args>, BrowserThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<BrowserThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<BrowserThread as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: closures::AktorEndCall<S, EM> + Send + 'static,
    End::Error: 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = AktorGroup;
    type Error = E;
    type Handles = cross_core::AktorCrossCore<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S: 'static, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorConfigured<S, AktorStart<Start, Args>, BrowserThread, End, (EM, E), Before, After>
where
    Before: crate::setup::closures::EachHook<<BrowserThread as crate::setup::AktorMode>::Each<S>>,
    After: crate::setup::closures::EachHook<<BrowserThread as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: closures::AktorEndCall<S, EM> + Send + 'static,
    End::Error: 'static,
{
    actor_fields!();

    fn closed(_: GroupCreation, _name: &str, group: &AktorGroup) -> <Self as Member>::Handles {
        let (handle, owner) = cross_core::closed_channel(group.killswitch().actor_id());
        drop(owner);
        handle
    }

    fn launch(self, mut context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<Self> {
        let setup = pair_start!(
            self,
            inputs,
            context,
            local_call,
            crate::setup::impls::pair_start,
            EM
        );

        let name = setup.name;
        let stuck = setup.kind.stuck;
        let kind = AktorExecution::BrowserThread;
        let owner_kill = context.group.killswitch();
        let (handle, open_owner) =
            cross_core::browser_channel(setup.capacity, owner_kill.actor_id());

        let start = setup.start;
        let end = setup.end;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
        } = setup.hooks;
        let (failed_start, init) = oneshot::channel();
        let (begin, accepted) = oneshot::channel();
        let label = name.clone();
        let owner_completion = handle.completion();

        let mailbox = handle.clone();
        let job = threads::insert(Box::new(move || {
            Box::pin(async move {
                if accepted.await.is_err() {
                    return Ok(());
                }

                let _mailbox = mailbox;
                let mut owner = open_owner();
                owner.manage_thread(label.clone(), owner_kill.clone());
                owner.hooks = CallHooks {
                    before_each: before_each.map(|hook| {
                        hook as Box<dyn FnMut(&mut S, crate::operation::AktorOperation)>
                    }),
                    after_each: after_each.map(|hook| {
                        hook as Box<dyn FnMut(&mut S, crate::operation::AktorOperation)>
                    }),
                    intervals: Vec::new(),
                };
                for interval in intervals {
                    owner.add_interval(
                        interval.every,
                        interval.run as Box<dyn AktorIntervalLogic<S>>,
                    );
                }

                let mut setup_failed = false;
                let result = owner
                    .run_prepared(
                        || async {
                            let error = match start().await {
                                Ok(state) => {
                                    if owner_kill.is_startup_aborted() {
                                        let failure = er_new!(
                                            LaunchError::new(AktorStartReason::Stopping),
                                            AktorGroupError::Stopping
                                        );
                                        let _ = failed_start.send(failure);
                                    }
                                    return Ok(state);
                                }
                                Err(error) => error,
                            };

                            let mut failure = LaunchError::init(error);
                            let message = failure.er_snapshot();
                            let mut unsent = None;
                            setup_failed = true;

                            let primary = owner_kill.startup_error_with(
                                label.clone(),
                                kind,
                                message.clone(),
                                |id| {
                                    failure.top.failure_id = Some(id);
                                    unsent = failed_start.send(failure).err();
                                },
                            );

                            drop(unsent);
                            Err(cross_core::RunErr::new(primary).er_save("startup", message))
                        },
                        |state| async {
                            let until = owner_kill.local_cleanup_turn().await?;
                            let result = crate::group::shutdown::end_within(until, stuck, async {
                                end.run(state).await
                            })
                            .await?;
                            Some(match result {
                                Ok(()) => Ok(()),
                                Err(failure) => {
                                    let error = crate::AktorCleanupError
                                        .er_save("cleanup", failure.report)
                                        .er_share();
                                    let primary =
                                        owner_kill.fail(AktorFailureInput::from_tree(er_new!(
                                            crate::AktorFailureSource::Actor {
                                                name: label.clone(),
                                                id: (),
                                                kind,
                                                phase: crate::AktorPhase::End,
                                            },
                                            error.clone()
                                        )));
                                    Err(er_new!(cross_core::RunErr::new(primary), error))
                                }
                            })
                        },
                    )
                    .await;

                if setup_failed || owner_completion.cleanup_failed() || owner_completion.ran_out() {
                    Ok(())
                } else {
                    match result {
                        Ok(()) => Ok(()),
                        Err((_, error)) => Err(er_new!(cross_core::OwnerError::Completion, error)),
                    }
                }
            })
        }));

        watch_thread(context.group, name, setup.kind, handle, job, begin, init)
    }
}

type ThreadLaunch<S, E> =
    Result<group::Launched<AktorGroup, cross_core::AktorCrossCore<S>, E>, StartFailure<E>>;

fn watch_thread<S: 'static, E: 'static>(
    mut group: AktorGroup,
    name: String,
    BrowserThread { program, stuck }: BrowserThread,
    handle: cross_core::AktorCrossCore<S>,
    job: u32,
    begin: oneshot::Sender<()>,
    mut init: oneshot::Receiver<StartFailure<E>>,
) -> ThreadLaunch<S, E> {
    let kind = AktorExecution::BrowserThread;
    let kill = group.killswitch();
    let id = kill.actor_id();
    let control = handle.control();
    let startup_failure = Rc::new(RefCell::new(None));
    let monitor_startup = startup_failure.clone();
    let failed = control.clone();
    let monitor_kill = kill.clone();
    let label = name.clone();

    let record = Rc::new(move |error: ErSharedTree<BrowserThreadErr>, phase| {
        let initialized = failed.completion().initialized();
        let failure = AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::Actor {
                id: (),
                name: label.clone(),
                kind,
                phase,
            },
            error.clone()
        ));

        if !initialized && monitor_startup.borrow().is_none() {
            *monitor_startup.borrow_mut() = Some(error.clone());
        }
        let receipt = monitor_kill.record_failure(failure, !initialized, |_| {});

        failed.finish_failed(
            er_new!(crate::cross_core::RunErr::new(receipt.0), error),
            receipt,
        );
    });

    let seen = record.clone();
    let phase = control.clone();
    let on_error = Closure::<dyn FnMut(JsValue)>::new(move |error| {
        let error = BrowserThreadErr::exited(crate::js::JsData::from(error)).er_share();
        seen(error, phase.completion().interrupted_phase());
    });

    let thread = match Thread::start(&program, job, &on_error) {
        Ok(thread) => Rc::new(thread),
        Err(error) => {
            threads::remove(job);
            let error = er_new!(
                AktorStartReason::WorkerHandshake,
                BrowserThreadErr::open(crate::js::JsData::from(error))
            );
            return Err(validation_error(&group, &name, kind, error));
        }
    };

    let shutdown = control.clone();
    let killing = match stuck {
        AktorStuck::Kill => true,
        AktorStuck::Leave => false,
    };
    let cancelling_calls = control.clone();
    let ended = control;
    let (finished, result) = oneshot::channel::<(bool, bool)>();
    let monitor = thread.clone();

    let cancel = thread.clone();
    let bootstrap = thread.clone();

    let registered = group.register_owner(
        crate::group::shutdown::OwnerRegistration {
            name: name.clone(),
            kind,
            stuck,
        },
        Box::new(move || {
            if threads::cancel(job) {
                bootstrap.cancel();
            }

            shutdown.shutdown();
        }),
        Box::new(move |last_cut| {
            if killing || last_cut {
                cancelling_calls.cancel_calls();
            }
        }),
        killing.then(|| {
            Box::new(move || {
                threads::cancel(job);
                cancel.cancel();
                false
            }) as Box<dyn FnOnce() -> bool>
        }),
        Box::pin(retired(kill.clone(), handle.completion(), result)),
    );

    wasm_bindgen_futures::spawn_local(async move {
        let outcome = monitor.wait().await;
        drop(on_error);
        let never_entered = threads::remove(job);

        let exited = outcome.err();
        let destroyed = monitor.destruction_error();
        let clean = exited.is_none() && destroyed.is_none();

        if let Some(error) = exited {
            let error = BrowserThreadErr::exited(crate::js::JsData::from(error)).er_share();
            record(error, ended.completion().interrupted_phase());
        }
        if let Some(error) = destroyed {
            let error = BrowserThreadErr::destroy(crate::js::JsData::from(error)).er_share();
            record(error, crate::AktorPhase::Drop);
        }
        if clean {
            ended.completion().succeed();
        }

        let _ = finished.send((monitor.retirement_received(), never_entered));
    });

    if let Err(error) = registered {
        threads::cancel(job);
        thread.cancel();
        return Err(er_new!(LaunchError::new(error.top.start_reason()), error));
    }
    if begin.send(()).is_err() {
        let error = er_new!(
            AktorStartReason::OwnerGone,
            "Browser thread dropped its start receiver"
        );
        return Err(validation_error(&group, &name, kind, error));
    }

    let watching = handle.downgrade();

    let watch_kill = kill.clone();
    wasm_bindgen_futures::spawn_local(async move {
        let stopping = core::pin::pin!(watch_kill.wait_stopping());
        let ended = core::pin::pin!(thread.wait());

        tokio::select! {
            () = stopping => {},
            _ = ended => {},
        }
        watching.group_stopped();
    });

    let waiting = handle.clone();
    let ready: crate::message::LocalFuture<'static, _> = Box::pin(async move {
        let completed = crate::group::shutdown::wait_rollback(&kill);
        let started = tokio::select! {
            biased;
            ready = waiting.observe_ready() => Some(ready),
            _ = completed => None,
        };

        if let Ok(failure) = init.try_recv() {
            return Err(failure);
        }

        match started {
            Some(Ok(())) => {}
            Some(Err(failure)) if !kill.is_stopping() => {
                let error = er_new!(AktorStartReason::WorkerHandshake, failure);
                return Err(validation_error(&group, &name, kind, error));
            }
            Some(Err(_)) | None => match startup_failure.borrow_mut().take() {
                Some(error) => {
                    return Err(er_new!(
                        LaunchError::new(AktorStartReason::WorkerHandshake),
                        error
                    ));
                }
                None => {
                    return Err(er_new!(
                        LaunchError::new(AktorStartReason::Stopping),
                        AktorGroupError::Stopping
                    ));
                }
            },
        }

        Ok(())
    });

    Ok((handle, ready, alloc::vec![id]))
}

async fn retired(
    observer: crate::AktorKillSwitch,
    completion: cross_core::Completion,
    result: oneshot::Receiver<(bool, bool)>,
) -> OwnerOutcome {
    let (received, never_entered) = match result.await {
        Ok(outcome) => {
            if !outcome.0 {
                observer.retirement_publisher_lost();
            }
            outcome
        }
        Err(error) => {
            observer.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::GroupDriver,
                error
            )));
            (false, false)
        }
    };
    let cleaned = completion.cleanup_completed();
    OwnerOutcome {
        retirement: match (received, cleaned || never_entered) {
            (true, true) => OwnerExit::Released,
            (true, false) => OwnerExit::Terminated,
            (false, _) => OwnerExit::StillRunning,
        },
        init: if never_entered {
            crate::InitState::NeverEntered
        } else {
            completion.init()
        },
        ran_past_grace: completion.cut_call(),
    }
}
