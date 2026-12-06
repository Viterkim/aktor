use super::*;
use crate::{
    AktorPhase, InitState, OwnerExit,
    owner_tasks::{Spawned, Work, scoped},
    panic::panic_tree,
    queue::{
        Admission,
        mailbox::{self, Received},
    },
};
use core::{future::poll_fn, pin::pin};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;

enum Ran {
    Call(Result<(), Box<dyn Any + Send>>),
    Spawned(Box<dyn Any + Send>),
    DependencyStopped,
    Forced,
}

enum Ending<T> {
    Ended(T),
    NotStarted,
    PastGrace,
    DependencyStopped,
}

/// Everything the actor holds. When a runtime drops the actor mid-way, each piece drops on its
/// own with its panic contained, one bad drop can't take the process down with the next.
struct Parts<S, M: Mail<S>, W: Work, End> {
    actor: String,
    kind: crate::AktorExecution,
    kill: AktorKillSwitch,
    receiver: mailbox::Receiver<M>,
    hooks: CallHooks<S>,
    intervals: Vec<Interval<M>>,
    spawned: Option<Spawned<W>>,
    state: Option<M::State>,
    end: Option<End>,
}
impl<S, M: Mail<S>, W: Work, End> Drop for Parts<S, M, W, End> {
    fn drop(&mut self) {
        use crate::group::shutdown::contain_with;
        let source = || crate::AktorFailureSource::Actor {
            id: (),
            name: self.actor.clone(),
            kind: self.kind,
            phase: AktorPhase::Drop,
        };

        contain_with(|| self.receiver.close(), &self.kill, source);
        for message in self.receiver.take_queued() {
            contain_with(|| drop(message), &self.kill, source);
        }
        for interval in self.intervals.drain(..) {
            contain_with(|| drop(interval), &self.kill, source);
        }

        contain_with(|| drop(self.spawned.take()), &self.kill, source);
        contain_with(|| drop(self.hooks.before_each.take()), &self.kill, source);
        contain_with(|| drop(self.hooks.after_each.take()), &self.kill, source);
        contain_with(|| drop(self.end.take()), &self.kill, source);
        contain_with(|| drop(self.state.take()), &self.kill, source);
    }
}

#[derive(Er)]
struct EndTimeout;
pub(crate) async fn serve<S, M, W, E, Start, End, EndFuture, Ready>(
    serve: Serve<S, M, Start, End, Ready>,
) where
    M: Mail<S> + Send + 'static,
    W: Work,
    E: 'static,
    Start: Future<Output = Result<M::State, (E, String)>>,
    End: FnOnce(M::State) -> EndFuture,
    EndFuture: Future<Output = Result<(), AktorCleanupFailure>>,
    Ready: FnOnce(Started<E>),
{
    let Serve {
        name,
        kind,
        kill,
        mailbox,
        handle,
        force,
        start,
        end,
        hooks,
        intervals,
        stuck,
        clock,
        yields,
        ready,
        mut report,
    } = serve;
    let Mailbox {
        receiver,
        jobs,
        admission,
        finished,
    } = mailbox;

    #[cfg(aktor_dedicated)]
    let retire = {
        let queue = receiver.retirer();
        let admission = admission.clone();
        let kill = kill.clone();

        Arc::new(move || {
            kill.retire_self();
            admission.close(&queue);
        })
    };
    let owner = jobs.owner.get().expect("registered actor").clone();
    let spawned = Spawned::<W>::new(
        admission.clone(),
        jobs,
        owner.clone(),
        #[cfg(aktor_dedicated)]
        retire,
    );
    let context = spawned.context();

    let mut parts = Parts {
        actor: name.clone(),
        kind,
        kill: kill.clone(),
        receiver,
        hooks,
        intervals,
        spawned: Some(spawned),
        state: None,
        end: Some(end),
    };

    scoped(context, async move {
        let mut ready = Some(ready);

        let mut start_phase = AktorPhase::Start;
        report.outcome.init = InitState::Entered;
        kill.init_evidence(InitState::Entered);
        let started = {
            let mut start = Box::pin(AssertUnwindSafe(start).catch_unwind());
            let mut cut = force.clone();
            let started = match parts.spawned.as_mut() {
                Some(spawned) => tokio::select! {
                    biased;
                    _ = kill.wait_stopping() => None,
                    started = &mut start => Some(started),
                    payload = spawned.serve() => {
                        start_phase = AktorPhase::Background;
                        Some(Err(payload))
                    },
                    _ = cut.wait_for(|forced| *forced) => None,
                },
                None => None,
            };

            report.dispose(start);
            started
        };

        let mut start_failed = |report: &mut Report,
                                phase,
                                init,
                                reason: ErSharedTree<crate::AktorStartReason>,
                                previous: Option<crate::Delivery>| {
            let publish = |id| {
                let mut error = crate::LaunchError::new(reason.top);
                error.init = init;
                error.failure_id = Some(id);
                tell(&mut ready, Started::Init(er_new!(error, reason.clone())));
            };
            match previous {
                Some(receipt) => publish(receipt.0),
                None => { report.fail_startup(phase, reason.clone(), publish); }
            }

        };

        match started {
            Some(Ok(Ok(state))) => {
                owner
                    .starting
                    .store(false, core::sync::atomic::Ordering::Release);
                report.outcome.init = InitState::Ready;
                kill.init_evidence(InitState::Ready);
                parts.state = Some(state);
            }
            Some(Ok(Err(error))) => {
                report.outcome.retirement = OwnerExit::Released;

                let (data, text) = error;
                let reason = crate::AktorStartReason::Init
                    .er_save("initializer", text)
                    .er_share();
                start_failed(&mut report, AktorPhase::Start, Some(data), reason, None);
            }
            Some(Err(payload)) => {
                crate::panic::each(payload, |payload, secondary| {
                    if secondary {
                        report.panicked(AktorPhase::Drop, payload);
                        return;
                    }
                    if payload.is::<crate::owner_tasks::JobPanic>() {
                        let receipt = report.panicked(AktorPhase::Background, payload);
                        let failure =
                            er_new!(receipt.failure().below(crate::AktorStartReason::Init))
                                .er_share();
                        start_failed(
                            &mut report,
                            AktorPhase::Background,
                            None,
                            failure,
                            Some(receipt),
                        );
                        return;
                    }

                    let failure =
                        er_new!(crate::AktorStartReason::Init, panic_tree(&payload)).er_share();
                    start_failed(&mut report, start_phase.clone(), None, failure, None);
                    report.dispose(payload);
                });
            }
            None => {
                report.outcome.retirement = OwnerExit::Released;
                admission.cut_jobs(&owner, false);
                tell(&mut ready, Started::Cut);
            }
        }

        let Some(state) = parts.state.as_mut() else {
            discard(&mut report, &admission, &mut parts.receiver, false);
            let_go(&mut report, parts);
            gone(&mut report, &admission, finished);
            report.finish();
            return;
        };

        let started = if kill.is_startup_aborted() {
            Started::Cut
        } else {
            Started::Ready
        };
        report.capture(AktorPhase::Start, || tell(&mut ready, started));

        let mut force_now = force;
        let mut draining = false;
        let mut forced = false;
        let mut budget = 32_u8;

        let serving = AssertUnwindSafe(async {
            let Some(spawned) = parts.spawned.as_mut() else {
                return;
            };

            let mut stopping = pin!(async { kill.wait_stopping().await }.fuse());

            for interval in parts.intervals.drain(..) {
                spawned.start(W::boxed(super::intervals::tick(
                    handle.clone(),
                    interval,
                    clock,
                )));
            }

            loop {
                if forced_now(&mut force_now) {
                    forced = true;
                    break;
                }

                if !draining && admission.is_closed() {
                    close(&mut report, &admission, &mut parts.receiver);
                    draining = true;
                }

                let mut message = tokio::select! {
                    biased;
                    payload = spawned.serve() => {
                        report.panicked(AktorPhase::Background, payload);
                        break;
                    },
                    next = parts.receiver.next() => match next {
                        Received::Message(message) => message,
                        Received::Closed => break,
                        Received::Nudged => continue,
                    },
                };

                let operation = message.operation();

                let mut call =
                    pin!(AssertUnwindSafe(message.run(state, &mut parts.hooks)).catch_unwind());

                // The call goes first, so work it spawns gets its first turn in the same poll. A
                // stop during a long call closes the mailbox right away, callers waiting for room
                // hear it now.
                let mut turn = crate::turn::Turn::default();
                let ran = loop {
                    tokio::select! {
                        biased;
                        ran = poll_fn(|cx| crate::turn::poll_turn(cx, call.as_mut(), &mut turn, || kill.is_stopping() || admission.is_closed())) => {
                            break match ran {
                                Some(result) => Ran::Call(result),
                                None => Ran::DependencyStopped,
                            };
                        },
                        payload = spawned.serve() => break Ran::Spawned(payload),
                        () = &mut stopping => {}
                        () = poll_fn(|cx| parts.receiver.poll_nudge(cx)) => {
                            if forced_now(&mut force_now) {
                                break Ran::Forced;
                            }

                            if !draining && admission.is_closed() {
                                close(&mut report, &admission, &mut parts.receiver);
                                draining = true;
                            }
                        },
                    }
                };

                match ran {
                    Ran::Call(Ok(())) => {}
                    Ran::Call(Err(payload)) => {
                        report.panicked(operation.phase(), payload);
                        break;
                    }
                    Ran::Spawned(payload) => {
                        report.panicked(AktorPhase::Background, payload);
                        break;
                    }
                    Ran::DependencyStopped => {
                        let failure = er_new!(report.source(operation.phase()), crate::report::DEPENDENCY_STOPPED);
                        report.failed(failure);
                    }
                    Ran::Forced => {
                        report.cut();
                        report.outcome.ran_past_grace = true;
                        forced = true;
                        break;
                    }
                }

                if yields {
                    budget -= 1;

                    if budget == 0 {
                        budget = 32;
                        clock::yield_owner().await;
                    }
                }
            }
        })
        .catch_unwind()
        .await;

        if let Err(payload) = serving {
            report.panicked(AktorPhase::Drop, payload);
        }

        // Cancelling between two calls throws the queued ones away, those were admitted too.
        // `retire` drops its queue on purpose, those callers settle as Discarded.
        discard(&mut report, &admission, &mut parts.receiver, forced);

        let mut force = force_now;
        if let Some(spawned) = parts.spawned.as_mut() {
            spawned.stop();
            loop {
                tokio::select! {
                    biased;
                    _ = force.wait_for(|cut| *cut) => {
                        break;
                    },
                    drained = spawned.drain() => match drained {
                        Some(payload) => { report.panicked(AktorPhase::Background, payload); }
                        None => break,
                    },
                }
            }
        }
        report.dispose(parts.spawned.take());

        let (Some(state), Some(end)) = (parts.state.take(), parts.end.take()) else {
            crate::message::consumed();
        };
        let mut ending = Box::pin(AssertUnwindSafe(async move { end(state).await }).catch_unwind());
        let until = kill.cleanup_turn(&mut force).await;
        let ended = match until {
            Some(until) => {
                // `end` waiting on an actor that's gone lets go right away like a call does,
                // instead of sitting out its grace. Waiting on a live one still waits.
                let mut within = pin!(crate::group::shutdown::end_within(until, stuck, &mut ending));
                let mut turn = crate::turn::Turn::default();

                tokio::select! {
                    biased;
                    _ = force.wait_for(|cut| *cut) => Ending::PastGrace,
                    ended = poll_fn(|cx| crate::turn::poll_turn(cx, within.as_mut(), &mut turn, || admission.is_closed())) => match ended {
                        Some(Some(ended)) => Ending::Ended(ended),
                        Some(None) => Ending::PastGrace,
                        None => Ending::DependencyStopped,
                    },
                }
            }
            None => Ending::NotStarted,
        };

        report.dispose(ending);

        match ended {
            Ending::Ended(Ok(Ok(()))) => {
                report.outcome.retirement = OwnerExit::Released;
            }
            Ending::Ended(Ok(Err(failure))) => {
                let saved = AktorCleanupError
                    .er_save("cleanup", failure.report)
                    .er_share();
                report.outcome.retirement = OwnerExit::Released;

                let delivery = report.failed(report.source(AktorPhase::End).er_add(saved));
                report.first_failure.get_or_insert(delivery);
                if let Some(panic) = failure.drop_panic {
                    report.failed(report.source(AktorPhase::Drop).er_add(panic));
                }
            }
            Ending::Ended(Err(payload)) => {
                report.panicked(AktorPhase::End, payload);
            }
            Ending::DependencyStopped => {
                report.outcome.retirement = OwnerExit::Released;

                let failure = er_new!(
                    report.source(AktorPhase::End),
                    crate::report::DEPENDENCY_STOPPED
                );
                let delivery = report.failed(failure);
                report.first_failure.get_or_insert(delivery);
            }
            Ending::NotStarted => {
                report.outcome.retirement = OwnerExit::EndNotStarted;
            }
            Ending::PastGrace => {
                report.outcome.ran_past_grace = true;
                report.failed(er_new!(report.source(AktorPhase::End), EndTimeout));
            }
        }

        let_go(&mut report, parts);

        gone(&mut report, &admission, finished);
        report.finish();
    })
    .await;
}

fn let_go<S, M: Mail<S>, W: Work, End>(report: &mut Report, mut parts: Parts<S, M, W, End>) {
    report.dispose(parts.spawned.take());
    report.dispose(parts.hooks.before_each.take());
    report.dispose(parts.hooks.after_each.take());

    report.dispose(parts.end.take());
    report.dispose(parts.state.take());
    report.dispose(parts);
}

fn gone(report: &mut Report, admission: &Admission, finished: watch::Sender<bool>) {
    if let Some(receipt) = admission.lost.get().or(report.first_failure.as_ref()) {
        admission.terminal.get_or_init(|| receipt.clone());
    }
    let failed = report.went_wrong() || admission.terminal.get().is_some();

    report.capture(AktorPhase::Drop, || {
        if failed {
            finished.send_replace(true);
        }

        drop(finished);
    });
}

/// Checked before every message. The version is one atomic load and the bool sits under the
/// watch's lock, so only a change pays for the lock. `wait_for` and `cleanup_turn` read the value
/// themselves, marking it seen here takes nothing from them.
fn forced_now(force: &mut watch::Receiver<bool>) -> bool {
    match force.has_changed() {
        Ok(false) => false,
        Ok(true) | Err(_) => *force.borrow_and_update(),
    }
}

fn tell<E, Ready: FnOnce(Started<E>)>(ready: &mut Option<Ready>, started: Started<E>) {
    if let Some(ready) = ready.take() {
        ready(started);
    }
}

fn close<M>(report: &mut Report, admission: &Arc<Admission>, receiver: &mut mailbox::Receiver<M>) {
    report.capture(AktorPhase::Drop, || admission.shutdown());
    report.capture(AktorPhase::Drop, || receiver.close());
}

fn discard<M>(
    report: &mut Report,
    admission: &Arc<Admission>,
    receiver: &mut mailbox::Receiver<M>,
    forced: bool,
) {
    close(report, admission, receiver);

    let queued = receiver.take_queued();
    if forced && !queued.is_empty() {
        report.cut();
        report.outcome.ran_past_grace = true;
    }

    for message in queued {
        report.dispose(message);
    }
}
