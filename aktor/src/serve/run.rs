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
use core::{future::poll_fn, pin::pin, task::Poll};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;

enum Ran {
    Call(Result<(), Box<dyn Any + Send>>),
    Spawned(Box<dyn Any + Send>),
    Lost,
    DependencyStopped,
    Forced,
}

enum Ending {
    Ended(std::thread::Result<Result<(), AktorCleanupFailure>>),
    NotStarted,
    PastGrace,
    DependencyStopped,
}

struct Inbox<M> {
    receiver: mailbox::Receiver<M>,
    admission: Arc<Admission>,
    force: watch::Receiver<bool>,
    draining: bool,
    forced: bool,
}

// Drops each piece in isolation so a panicking destructor won't abort on the next one.
struct Parts<S, M: Mail<S>, W: Work, End> {
    owner: Arc<JobOwner>,
    inbox: Inbox<M>,
    hooks: CallHooks<S>,
    intervals: Vec<Interval<M>>,
    spawned: Option<Spawned<W>>,
    state: Option<M::State>,
    end: Option<End>,
}
impl<S, M: Mail<S>, W: Work, End> Drop for Parts<S, M, W, End> {
    fn drop(&mut self) {
        use crate::group::shutdown::contain_with;
        let source = || self.owner.source(AktorPhase::Drop);
        let kill = &self.owner.kill;

        contain_with(|| self.inbox.receiver.close(), kill, source);
        for message in self.inbox.receiver.take_queued() {
            contain_with(|| drop(message), kill, source);
        }
        for interval in self.intervals.drain(..) {
            contain_with(|| drop(interval), kill, source);
        }

        contain_with(|| drop(self.spawned.take()), kill, source);
        contain_with(|| drop(self.hooks.before_each.take()), kill, source);
        contain_with(|| drop(self.hooks.after_each.take()), kill, source);
        contain_with(|| drop(self.end.take()), kill, source);
        contain_with(|| drop(self.state.take()), kill, source);
    }
}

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
        mailbox,
        handle,
        job_owner,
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
        let owner = job_owner.clone();

        Arc::new(move || {
            owner.kill.retire_self();
            admission.close(&queue);
        })
    };
    let spawned = Spawned::<W>::new(
        admission.clone(),
        jobs,
        job_owner.clone(),
        #[cfg(aktor_dedicated)]
        retire,
    );
    let context = spawned.context();

    let mut parts = Parts {
        owner: job_owner,
        inbox: Inbox {
            receiver,
            admission,
            force,
            draining: false,
            forced: false,
        },
        hooks,
        intervals,
        spawned: Some(spawned),
        state: None,
        end: Some(end),
    };

    scoped(context, async move {
        let mut ready = Some(ready);
        let kill = &parts.owner.kill;

        let mut start_phase = AktorPhase::Start;
        report.outcome.init = InitState::Entered;
        kill.init_evidence(InitState::Entered);
        let started = {
            let mut start = Box::pin(AssertUnwindSafe(start).catch_unwind());
            let started = match parts.spawned.as_mut() {
                Some(spawned) => tokio::select! {
                    biased;
                    _ = kill.wait_stopping() => None,
                    started = &mut start => Some(started),
                    payload = spawned.serve() => {
                        start_phase = AktorPhase::Background;
                        Some(Err(payload))
                    },
                    _ = parts.inbox.force.wait_for(cut) => None,
                },
                None => None,
            };

            report.dispose(start);
            started
        };

        let mut publish = |id, init, reason: ErSharedTree<crate::AktorStartReason>| {
            let mut error = crate::LaunchError::new(reason.top);
            error.init = init;
            error.failure_id = Some(id);
            tell(&mut ready, Started::Init(er_new!(error, reason)));
        };

        match started {
            Some(Ok(Ok(state))) => {
                parts.owner
                    .starting
                    .store(false, core::sync::atomic::Ordering::Release);
                report.outcome.init = InitState::Ready;
                kill.init_evidence(InitState::Ready);
                parts.state = Some(state);
            }
            Some(Ok(Err((data, text)))) => {
                report.outcome.retirement = OwnerExit::Released;

                let mut init = Some(data);
                let reason = crate::AktorStartReason::Init
                    .er_save("initializer", text)
                    .er_share();
                report.fail_startup(AktorPhase::Start, reason, &mut |id, reason| {
                    publish(id, init.take(), reason);
                });
            }
            Some(Err(payload)) => {
                start_panicked(&mut report, start_phase, payload, &mut |id, reason| {
                    publish(id, None, reason);
                });
            }
            None => {
                report.outcome.retirement = OwnerExit::Released;
                parts.inbox.admission.cut_jobs(&parts.owner, false);
                tell(&mut ready, Started::Cut);
            }
        }

        let Some(state) = parts.state.as_mut() else {
            discard(&mut report, &mut parts.inbox);
            let_go(&mut report, parts);
            gone(&mut report, finished);
            report.finish();
            return;
        };

        let started = if kill.is_startup_aborted() {
            Started::Cut
        } else {
            Started::Ready
        };
        report.capture(AktorPhase::Start, || tell(&mut ready, started));

        let serving = AssertUnwindSafe(async {
            let Some(spawned) = parts.spawned.as_mut() else {
                return;
            };

            for interval in parts.intervals.drain(..) {
                spawned.start(W::boxed(super::intervals::tick(
                    handle.clone(),
                    interval,
                    clock,
                )));
            }

            receive(
                state,
                &mut parts.inbox,
                &mut parts.hooks,
                spawned,
                &mut report,
                kill,
                yields,
            )
            .await;
        })
        .catch_unwind()
        .await;

        if let Err(payload) = serving {
            report.panicked(AktorPhase::Drop, payload);
        }

        discard(&mut report, &mut parts.inbox);
        let force = &mut parts.inbox.force;
        if let Some(spawned) = parts.spawned.as_mut() {
            drain(spawned, force, &mut report).await;
        }
        report.dispose(parts.spawned.take());

        let (Some(state), Some(end)) = (parts.state.take(), parts.end.take()) else {
            crate::message::consumed();
        };
        let mut ending = Box::pin(AssertUnwindSafe(async move { end(state).await }).catch_unwind());
        let until = kill.cleanup_turn(force).await;
        let ended = match until {
            Some(until) => {
                let mut within = pin!(crate::group::shutdown::end_within(until, stuck, &mut ending));
                let mut turn = crate::turn::Turn::default();

                tokio::select! {
                    biased;
                    _ = force.wait_for(cut) => Ending::PastGrace,
                    ended = poll_fn(|cx| crate::turn::poll_turn(cx, within.as_mut(), &mut turn, || parts.inbox.admission.is_closed())) => match ended {
                        Some(Some(ended)) => Ending::Ended(ended),
                        Some(None) => Ending::PastGrace,
                        None => Ending::DependencyStopped,
                    },
                }
            }
            None => Ending::NotStarted,
        };

        report.dispose(ending);
        record_end(&mut report, ended);

        let_go(&mut report, parts);

        gone(&mut report, finished);
        report.finish();
    })
    .await;
}

fn start_panicked(
    report: &mut Report,
    phase: AktorPhase,
    payload: Box<dyn Any + Send>,
    publish: &mut dyn FnMut(crate::FailureId, ErSharedTree<crate::AktorStartReason>),
) {
    crate::panic::each(payload, |payload, secondary| {
        if secondary {
            report.panicked(AktorPhase::Drop, payload);
            return;
        }
        if payload.is::<crate::owner_tasks::JobPanic>() {
            let receipt = report.panicked(AktorPhase::Background, payload);
            let failure =
                er_new!(receipt.failure().below(crate::AktorStartReason::Init)).er_share();
            publish(receipt.0, failure);
            return;
        }

        let failure = er_new!(crate::AktorStartReason::Init, panic_tree(&payload)).er_share();
        report.fail_startup(phase.clone(), failure, publish);
        report.dispose(payload);
    });
}

async fn receive<S, M: Mail<S>, W: Work>(
    state: &mut M::State,
    inbox: &mut Inbox<M>,
    hooks: &mut CallHooks<S>,
    spawned: &mut Spawned<W>,
    report: &mut Report,
    kill: &AktorKillSwitch,
    yields: bool,
) {
    let mut budget = 32_u8;
    let stopping = async {
        #[cfg(aktor_dedicated)]
        if W::STAYS {
            return kill.thread_stopping().await;
        }

        kill.wait_stopping().await;
    };
    let mut stopping = pin!(stopping.fuse());

    loop {
        if forced_now(report, inbox) {
            break;
        }

        let mut message = tokio::select! {
            biased;
            () = &mut stopping => {
                spawned.wake_jobs();
                continue;
            }
            payload = spawned.serve() => {
                report.panicked(AktorPhase::Background, payload);
                break;
            },
            next = inbox.receiver.next::<S>() => match next {
                Received::Message(message) => message,
                Received::Closed => break,
                Received::Nudged => continue,
            },
        };

        let operation = message.operation();

        let mut call = pin!(AssertUnwindSafe(message.run(state, hooks)).catch_unwind());

        // Poll the call first so anything it spawns gets a turn in the same poll.
        let mut turn = crate::turn::Turn::default();
        let mut polled = false;
        let ran = loop {
            tokio::select! {
                biased;
                ran = poll_fn(|cx| {
                    // Closing can wake the very call a push just reported stuck.
                    if polled
                        && inbox.admission.lost.get().is_some()
                        && !inbox.receiver.is_receiving()
                    {
                        return Poll::Ready(Ran::Lost);
                    }
                    polled = true;

                    let result = crate::turn::poll_turn(cx, call.as_mut(), &mut turn, || {
                        kill.is_stopping() || inbox.admission.is_closed()
                    });
                    result.map(|output| match output {
                        Some(result) => Ran::Call(result),
                        None => Ran::DependencyStopped,
                    })
                }) => break ran,
                payload = spawned.serve() => break Ran::Spawned(payload),
                () = &mut stopping => spawned.wake_jobs(),
                () = poll_fn(|cx| inbox.receiver.poll_nudge(cx)) => {
                    if forced_now(report, inbox) {
                        break Ran::Forced;
                    }
                },
            }
        };

        match ran {
            Ran::Call(Ok(())) => inbox.receiver.finished(),
            Ran::Call(Err(payload)) => {
                report.panicked(operation.phase(), payload);
                break;
            }
            Ran::Spawned(payload) => {
                report.panicked(AktorPhase::Background, payload);
                break;
            }
            Ran::Lost => break,
            Ran::DependencyStopped => {
                let failure = er_new!(
                    report.source(operation.phase()),
                    crate::report::DEPENDENCY_STOPPED
                );
                report.failed(failure);
            }
            Ran::Forced => {
                report.cut(operation.phase());
                report.outcome.ran_past_grace = true;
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
}

async fn drain<W: Work>(
    spawned: &mut Spawned<W>,
    force: &mut watch::Receiver<bool>,
    report: &mut Report,
) {
    spawned.stop();

    loop {
        tokio::select! {
            biased;
            _ = force.wait_for(cut) => break,
            drained = spawned.drain() => match drained {
                Some(payload) => { report.panicked(AktorPhase::Background, payload); }
                None => break,
            },
        }
    }
}

#[derive(Er)]
struct EndTimeout;
fn record_end(report: &mut Report, ended: Ending) {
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
}

fn let_go<S, M: Mail<S>, W: Work, End>(report: &mut Report, mut parts: Parts<S, M, W, End>) {
    report.dispose(parts.spawned.take());
    report.dispose(parts.hooks.before_each.take());
    report.dispose(parts.hooks.after_each.take());

    report.dispose(parts.end.take());
    report.dispose(parts.state.take());
    report.dispose(parts);
}

fn gone(report: &mut Report, finished: crate::group::watch::Sender<bool>) {
    let admission = &report.admission;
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

fn cut(forced: &bool) -> bool {
    *forced
}

// Avoids the watch lock on the hot path, `wait_for` and `cleanup_turn` still read the value.
fn forced_now<M>(report: &mut Report, inbox: &mut Inbox<M>) -> bool {
    let forced = match inbox.force.has_changed() {
        Ok(false) => false,
        Ok(true) | Err(_) => *inbox.force.borrow_and_update(),
    };
    if forced {
        inbox.forced = true;
        return true;
    }

    if !inbox.draining && inbox.admission.is_closed() {
        close(report, inbox);
        inbox.draining = true;
    }
    false
}

fn tell<E, Ready: FnOnce(Started<E>)>(ready: &mut Option<Ready>, started: Started<E>) {
    if let Some(ready) = ready.take() {
        ready(started);
    }
}

fn close<M>(report: &mut Report, inbox: &mut Inbox<M>) {
    report.capture(AktorPhase::Drop, || inbox.admission.shutdown());
    report.capture(AktorPhase::Drop, || inbox.receiver.close());
}

fn discard<M>(report: &mut Report, inbox: &mut Inbox<M>) {
    close(report, inbox);

    let queued = inbox.receiver.take_queued();
    if inbox.forced && !queued.is_empty() {
        report.cut(AktorPhase::Runner);
        report.outcome.ran_past_grace = true;
    }

    for message in queued {
        report.dispose(message);
    }
}
