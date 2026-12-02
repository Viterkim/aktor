use super::*;
use crate::setup::arguments::LocalStart;
use crate::{
    AktorGroup, AktorStuck, OwnerExit, OwnerOutcome, cross_core,
    local::hooks::CallHooks,
    threads::{self, Thread},
};
use alloc::rc::Rc;
use core::cell::{Cell, RefCell};
use tokio::sync::oneshot;

#[derive(Er)]
enum BrowserThreadErr {
    Open(crate::js::JsData),
    Exited(crate::js::JsData),
    Destroy(crate::js::JsData),
}
impl<S: 'static, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Member
    for AktorNew<S, AktorStart<Start, Args>, kind::BrowserThread, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<kind::BrowserThread as crate::setup::AktorMode>::Each<S>>,
    After:
        crate::setup::closures::EachHook<<kind::BrowserThread as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: closures::AktorEndCall<S, EM> + Send + 'static,
    End::Error: Send + Sync + 'static,
{
    type Inputs = Args;

    type Dependency = Self::Handles;
    type Membership = crate::setup::AktorGroupMember;
    type Group = AktorGroup;
    type Error = E;
    type Handles = cross_core::Handle<S>;
    type Opened = ();
    type Pending = Self::Handles;
}

impl<S: 'static, Args: 'static + Send, Start, End, EM: 'static, E, X, Before, After> Launch
    for AktorNew<S, AktorStart<Start, Args>, kind::BrowserThread, End, (EM, E), Before, After>
where
    Before:
        crate::setup::closures::EachHook<<kind::BrowserThread as crate::setup::AktorMode>::Each<S>>,
    After:
        crate::setup::closures::EachHook<<kind::BrowserThread as crate::setup::AktorMode>::Each<S>>,
    Start: LocalStart<Args, Output = Result<S, X>> + Send + 'static,
    X: Into<(E, String)> + 'static,
    E: Send + 'static,
    End: closures::AktorEndCall<S, EM> + Send + 'static,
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

    fn begin(&self, _: GroupCreation, group: &mut AktorGroup) -> ErResult<(), AktorStartReason> {
        group.start().er_with(|error| error.start_reason())
    }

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
        let handshake = || LaunchError::new(AktorStartReason::WorkerHandshake);
        let fail = |error| validation_error(&context.group, &name, kind, error);
        let (handle, open_owner) =
            cross_core::browser_channel(setup.capacity, context.group.killswitch().actor_id());

        let start = setup.start;
        let end = setup.end;
        let AktorHooks {
            intervals,
            before_each,
            after_each,
        } = setup.hooks;
        let (failed_start, mut init) = oneshot::channel();
        let (begin, accepted) = oneshot::channel();
        let kill = context.group.killswitch();
        let id = kill.actor_id();
        let owner_kill = kill.clone();
        let label = name.clone();
        let completion = handle.completion();
        let owner_completion = completion.clone();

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
                    before_each: before_each
                        .map(|hook| hook as Box<dyn FnMut(&mut S, crate::operation::Operation)>),
                    after_each: after_each
                        .map(|hook| hook as Box<dyn FnMut(&mut S, crate::operation::Operation)>),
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
                                        // The owning group records this failure even if the start receipt is gone.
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
                                    let primary = owner_kill.fail(
                                        er_new!(
                                            crate::AktorFailureSource::Actor {
                                                name: label.clone(),
                                                id: (),
                                                kind,
                                                phase: crate::AktorPhase::End,
                                            },
                                            error.clone()
                                        )
                                        .into(),
                                    );
                                    Err(er_new!(cross_core::RunErr::new(primary), error))
                                }
                            })
                        },
                    )
                    .await;

                // These already reached the report, the job itself didn't fail.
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
        let thread = match Thread::start(&setup.kind.program, job) {
            Ok(thread) => Rc::new(thread),
            Err(error) => {
                threads::remove(job);
                let error = er_new!(
                    AktorStartReason::WorkerHandshake,
                    BrowserThreadErr::open(crate::js::JsData::from(error))
                );
                return Err(fail(error));
            }
        };

        let bootstrap_cancelled = Rc::new(Cell::new(false));
        let cancelled_bootstrap = bootstrap_cancelled.clone();
        let stopping_bootstrap = bootstrap_cancelled.clone();
        let control = handle.control();
        let shutdown = control.clone();
        let killing = stuck == AktorStuck::Kill;
        let cancelling_calls = control.clone();
        let failed = control;
        let startup_failure = Rc::new(RefCell::new(None));
        let monitor_startup = startup_failure.clone();
        let (finished, result) = oneshot::channel::<(bool, bool)>();
        let monitor = thread.clone();
        let monitor_kill = kill.clone();
        let label = name.clone();

        let cancel = thread.clone();
        let bootstrap = thread.clone();

        let observer = kill.clone();
        let registered = context.group.register_owner(
            crate::group::shutdown::OwnerRegistration {
                name: name.clone(),
                kind,
                stuck,
            },
            Box::new(move || {
                if threads::remove(job) {
                    stopping_bootstrap.set(true);
                    bootstrap.cancel();
                }

                shutdown.shutdown();
            }),
            Box::new(move |last_cut| {
                if killing || last_cut {
                    cancelling_calls.cancel_calls();
                }
            }),
            // Aborting the job doesn't stop the thread right away, so it isn't gone for sure.
            killing.then(|| {
                Box::new(move || {
                    threads::remove(job);
                    cancel.cancel();
                    false
                }) as Box<dyn FnOnce() -> bool>
            }),
            Box::pin(async move {
                let (received, never_entered) = match result.await {
                    Ok(outcome) => {
                        if !outcome.0 {
                            observer.retirement_publisher_lost();
                        }
                        outcome
                    }
                    Err(error) => {
                        observer
                            .fail(er_new!(crate::AktorFailureSource::GroupDriver, error).into());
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
            }),
        );

        wasm_bindgen_futures::spawn_local(async move {
            let error =
                monitor.wait().await.err().map(|error| {
                    BrowserThreadErr::exited(crate::js::JsData::from(error)).er_share()
                });
            let never_entered = threads::remove(job) || cancelled_bootstrap.get();

            if let Some(error) = error.filter(|_| !cancelled_bootstrap.get()) {
                let initialized = failed.completion().initialized();
                let failure = er_new!(
                    crate::AktorFailureSource::Actor {
                        id: (),
                        name: label.clone(),
                        kind,
                        phase: failed.completion().interrupted_phase(),
                    },
                    error.clone()
                )
                .into();

                if !initialized {
                    *monitor_startup.borrow_mut() = Some(error.clone());
                }
                let receipt = monitor_kill.record_failure(failure, !initialized, |_| {});

                failed.finish_failed(
                    er_new!(crate::cross_core::RunErr::new(receipt.0), error),
                    receipt,
                );
            }

            if let Some(error) = monitor.destruction_error() {
                let report = BrowserThreadErr::destroy(crate::js::JsData::from(error)).er_share();
                let receipt = monitor_kill.record_failure(
                    er_new!(
                        crate::AktorFailureSource::Actor {
                            id: (),
                            name: label,
                            kind,
                            phase: crate::AktorPhase::Drop,
                        },
                        report.clone()
                    )
                    .into(),
                    false,
                    |_| {},
                );
                if !failed.completion().initialized() && monitor_startup.borrow().is_none() {
                    *monitor_startup.borrow_mut() = Some(report.clone());
                }
                failed.finish_failed(
                    er_new!(crate::cross_core::RunErr::new(receipt.0), report),
                    receipt,
                );
            }
            // The group may already have reported the missing retirement.
            let _ = finished.send((monitor.retirement_received(), never_entered));
        });

        if let Err(error) = registered {
            bootstrap_cancelled.set(true);
            threads::remove(job);
            thread.cancel();
            return Err(er_new!(LaunchError::new(error.top.start_reason()), error));
        }
        if begin.send(()).is_err() {
            let error = er_new!(
                AktorStartReason::OwnerGone,
                "Browser thread dropped its start receiver"
            );
            return Err(validation_error(&context.group, &name, kind, error));
        }

        // Wake the owner even if its queue already closed.
        let watching = handle.downgrade();

        let ending = thread.clone();
        let watch_kill = kill.clone();

        // An actor that ends closes its group too, so the watcher ends with either.
        wasm_bindgen_futures::spawn_local(async move {
            let stopping = core::pin::pin!(watch_kill.wait_stopping());
            let ended = core::pin::pin!(ending.wait());

            tokio::select! {
                () = stopping => {},
                _ = ended => {},
            }
            watching.group_stopped();
        });

        let waiting = handle.clone();
        let group = context.group;
        let ready: crate::message::LocalFuture<'static, _> = Box::pin(async move {
            let context = AktorStartContext {
                group,
                prerequisites: Vec::new(),
            };
            let handle = waiting;

            let completed = crate::group::shutdown::wait_rollback(&context.group.killswitch());
            let started = tokio::select! {
                biased;
                ready = handle.observe_ready() => Some(ready),
                _ = completed => None,
            };

            if let Ok(failure) = init.try_recv() {
                return Err(failure);
            }

            match started {
                Some(Ok(())) => {}
                Some(Err(failure)) if !kill.is_stopping() => {
                    let error = er_new!(AktorStartReason::WorkerHandshake, failure);
                    return Err(validation_error(&context.group, &name, kind, error));
                }
                Some(Err(_)) | None => match startup_failure.borrow_mut().take() {
                    Some(error) => return Err(er_new!(handshake(), error)),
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
}
