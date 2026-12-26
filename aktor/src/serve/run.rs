use super::*;
use crate::{
    AktorNext, AktorPhase, InitState, OwnerExit,
    operation::turns::Turns,
    owner_tasks::{Spawned, Work, scoped},
    panic::{Caught, catch, panics_in},
    queue::{
        Admission,
        mailbox::{self, Received},
    },
    report::EndTimeout,
    waker::Quiet,
};
use core::{
    future::poll_fn,
    ops::ControlFlow,
    pin::pin,
    task::{Poll, ready},
};

enum Next<M> {
    Mail(Received<M>),
    Stopping,
    Turn,
}

enum Ran {
    Call(Result<(), Box<dyn Any + Send>>),
    Lost,
    DependencyStopped,
    Forced,
}

enum Ending {
    Ended(std::thread::Result<Result<(), AktorCleanupFailure>>),
    NotStarted,
    PastGrace(Option<crate::AktorOperation>),
}

struct Inbox<M> {
    receiver: mailbox::Receiver<M>,
    admission: Arc<Admission>,
    force: watch::Receiver<Option<Cut>>,
    draining: bool,
    forced: bool,
}

// We catch panics one field at a time, two panicking destructors at once would abort the process.
struct Parts<M: Mail, W: Work, End> {
    owner: Arc<JobOwner>,
    inbox: Inbox<M>,
    hooks: CallHooks<dyn Any>,
    intervals: Vec<Interval<M>>,
    spawned: Option<Spawned<W>>,
    state: Option<M::State>,
    end: Option<End>,
}
impl<M: Mail, W: Work, End> Drop for Parts<M, W, End> {
    fn drop(&mut self) {
        use crate::group::shutdown::contain_with;
        let source = || self.owner.source(AktorPhase::Drop);
        let kill = &self.owner.kill;

        self.inbox.receiver.close();
        for message in self.inbox.receiver.take_queued(&self.owner) {
            contain_with(|| message.discard(), kill, source);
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

pub(crate) fn serve<M, W, Start, End, EndFuture>(
    serve: Serve<M, Start, End>,
) -> impl Future<Output = ()>
where
    M: Mail + Send + 'static,
    W: Work,
    Start: Future<Output = Init<M::State>>,
    End: FnOnce(M::State) -> EndFuture,
    EndFuture: Future<Output = Result<(), AktorCleanupFailure>>,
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
        ready,
        mut report,
    } = serve;
    let Mailbox {
        receiver,
        jobs,
        admission,
        finished,
    } = mailbox;

    let spawned = Spawned::<W>::new(admission.clone(), jobs, job_owner.clone());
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

        report.outcome.init = InitState::Entered;
        kill.init_evidence(InitState::Entered);
        let started = {
            let mut start = Box::pin(Caught::new(start));
            let started = match parts.spawned.as_mut() {
                Some(spawned) => tokio::select! {
                    biased;
                    _ = kill.wait_stopping() => None,
                    started = &mut start => Some(started),
                    never = spawned.serve() => match never {},
                    _ = parts.inbox.force.wait_for(cut) => None,
                },
                None => None,
            };

            report.dispose(start);
            started
        };

        let mut publish = |id, init, reason: ErSharedTree<crate::AktorStartReason>| {
            let error = crate::LaunchError {
                reason: reason.top,
                failure_id: Some(id),
                init,
            };
            tell(&mut ready, Started::Init(er_new!(error, reason)));
        };

        match started {
            Some(Ok(Ok(state))) => {
                parts
                    .owner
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
                    .er_save("what your `start` returned", text)
                    .er_share();
                report.fail_startup(AktorPhase::Start, reason, &mut |id, reason| {
                    publish(id, init.take(), reason);
                });
            }
            Some(Err(payload)) => {
                start_panicked(&mut report, payload, &mut |id, reason| {
                    publish(id, None, reason);
                });
            }
            None => {
                report.outcome.retirement = OwnerExit::Released;
                tell(&mut ready, Started::Cut);
            }
        }

        let Some(state) = parts.state.as_mut() else {
            drain(&mut parts.inbox, &mut parts.spawned, &mut report).await;
            parts.inbox.admission.refuse_jobs();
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

        let serving = Caught::new(async {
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
                clock,
            )
            .await;
        })
        .await;

        if let Err(payload) = serving {
            report.panicked(AktorPhase::Drop, payload);
        }

        drain(&mut parts.inbox, &mut parts.spawned, &mut report).await;

        let (Some(state), Some(end)) = (parts.state.take(), parts.end.take()) else {
            crate::message::consumed();
        };
        let mut ending = Box::pin(Caught::new(async move { end(state).await }));
        let force = &mut parts.inbox.force;
        let until = match &mut parts.spawned {
            Some(spawned) => tokio::select! {
                biased;
                until = kill.cleanup_turn(force) => until,
                never = spawned.serve() => match never {},
            },
            None => kill.cleanup_turn(force).await,
        };
        let ended = match until {
            Some(until) => {
                let mut turn = crate::turn::Turn::default();
                let mut began = false;
                let spawned = &mut parts.spawned;
                let end = poll_fn(|cx| {
                    began = true;
                    let ended = turn.poll_end(cx, ending.as_mut());
                    // `end` can wait for a job it just started.
                    if let Some(spawned) = spawned {
                        spawned.poll_serve(cx);
                    }
                    ended
                });

                let result = tokio::select! {
                    biased;
                    _ = force.wait_for(|cut| Cut::ends(*cut)) => None,
                    ended = crate::group::shutdown::end_within(until, kill, stuck, end) => ended,
                };
                match result {
                    Some(ended) => Ending::Ended(ended),
                    None if began => Ending::PastGrace(turn.waiting()),
                    None => Ending::NotStarted,
                }
            }
            None => Ending::NotStarted,
        };

        record_end(&mut report, ended);
        report.dispose(ending);

        if let Some(spawned) = &mut parts.spawned {
            tokio::select! {
                biased;
                _ = parts.inbox.force.wait_for(|cut| Cut::ends(*cut)) => {
                    parts.inbox.admission.refuse_jobs();
                    report.outcome.ran_past_grace |= parts.inbox.admission.has_jobs();
                    report.capture(AktorPhase::Drop, || spawned.cut());
                }
                _ = spawned.drain(Admission::jobs_over) => {}
            }
        }

        let_go(&mut report, parts);

        gone(&mut report, finished);
        report.finish();
    })
}

fn start_panicked(
    report: &mut Report,
    payload: Box<dyn Any + Send>,
    publish: &mut dyn FnMut(crate::FailureId, ErSharedTree<crate::AktorStartReason>),
) {
    crate::panic::each(payload, |payload, secondary| {
        if secondary {
            report.panicked(AktorPhase::Drop, payload);
            return;
        }

        let failure = er_new!(crate::AktorStartReason::Init, panics_in(&payload)).er_share();
        report.fail_startup(AktorPhase::Start, failure, publish);
        report.dispose(payload);
    });
}

async fn receive<M: Mail, W: Work>(
    state: &mut M::State,
    inbox: &mut Inbox<M>,
    hooks: &mut CallHooks<dyn Any>,
    spawned: &mut Spawned<W>,
    report: &mut Report,
    kill: &AktorKillSwitch,
    clock: Clock,
) {
    let mut budget = 32_u8;
    let has_turn = hooks.turn.is_some();
    let mut turns = Turns::new(has_turn);
    let mut turn_budget = 32_u8;
    let stopping = pin!(kill.wait_stopping());
    let mut stopping = Quiet::new(stopping);
    let mut nudged = true;

    loop {
        if nudged && forced_now(inbox) {
            break;
        }
        nudged = false;

        if turns.due {
            turns.due = false;

            match own_turn(state, inbox, hooks, spawned, &mut stopping, report).await {
                ControlFlow::Continue(next) => turns.next = next,
                ControlFlow::Break(()) => break,
            }
        }
        drain_if_closed(inbox);

        let next = poll_fn(|cx| {
            if stopping.poll(cx).is_ready() {
                return Poll::Ready(Next::Stopping);
            }
            spawned.poll_serve(cx);

            if let Poll::Ready(mail) = inbox.receiver.poll_mail(cx) {
                return Poll::Ready(Next::Mail(mail));
            }
            if !has_turn {
                return Poll::Pending;
            }
            // Without coop budget `poll_mail` is pending even when a call waits. Tokio wakes us again for that one.
            #[cfg(aktor_tokio)]
            if !tokio::task::coop::has_budget_remaining() {
                return Poll::Pending;
            }

            turns
                .poll(cx, |at| Box::pin(clock.wait_until(at)))
                .map(|()| Next::Turn)
        })
        .await;

        let mut message = match next {
            Next::Mail(Received::Message(message)) => message,
            Next::Mail(Received::Closed) => break,
            Next::Mail(Received::Nudged) => {
                nudged = true;
                continue;
            }
            Next::Stopping => {
                spawned.wake_jobs();
                continue;
            }
            Next::Turn => {
                turns.due = true;
                turn_budget -= 1;

                if turn_budget == 0 {
                    turn_budget = 32;
                    clock::yield_owner().await;
                }
                continue;
            }
        };

        let operation = message.operation();
        #[cfg(aktor_browser_threads)]
        let running = inbox.receiver.running(&message);

        let mut call = pin!(Caught::new(message.run(state, hooks)));

        // When the call goes pending, run the job it just spawned in the same poll.
        let mut turn = crate::turn::Turn::default();
        let mut polled = false;
        let ran = poll_fn(|cx| {
            loop {
                // Closing can wake the very call that a push just reported stuck.
                if polled && inbox.admission.lost.get().is_some() && !inbox.receiver.is_receiving()
                {
                    return Poll::Ready(Ran::Lost);
                }
                polled = true;

                let result = crate::turn::poll_turn(cx, call.as_mut(), &mut turn, || {
                    kill.is_stopping() || inbox.admission.is_closed()
                });
                if let Poll::Ready(output) = result {
                    return Poll::Ready(match output {
                        Some(result) => Ran::Call(result),
                        None => Ran::DependencyStopped,
                    });
                }

                spawned.poll_serve(cx);
                if stopping.poll(cx).is_ready() {
                    spawned.wake_jobs();
                    continue;
                }

                ready!(inbox.receiver.poll_nudge(cx));
                if forced_now(inbox) {
                    return Poll::Ready(Ran::Forced);
                }
                drain_if_closed(inbox);
            }
        })
        .await;

        match ran {
            Ran::Call(Ok(())) => inbox.receiver.finished(),
            Ran::Call(Err(payload)) => {
                report.panicked(operation.phase(), payload);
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
        turns.due = has_turn;

        if clock.yields() {
            budget -= 1;

            if budget == 0 {
                budget = 32;
                #[cfg(aktor_browser_threads)]
                drop(running);
                clock::yield_owner().await;
            }
        }
    }
}

async fn own_turn<M: Mail, W: Work, Stopping: Future<Output = ()> + Unpin>(
    state: &mut M::State,
    inbox: &mut Inbox<M>,
    hooks: &mut CallHooks<dyn Any>,
    spawned: &mut Spawned<W>,
    stopping: &mut Quiet<Stopping>,
    report: &mut Report,
) -> ControlFlow<(), AktorNext> {
    let Some(turn) = &mut hooks.turn else {
        return ControlFlow::Continue(AktorNext::AfterCall);
    };

    // This only waits when an interval took the state and never gave it back.
    let ran = poll_fn(|cx| {
        loop {
            #[cfg(aktor_browser_threads)]
            report
                .owner
                .in_turn
                .store(true, core::sync::atomic::Ordering::Release);
            let ran = catch(|| turn(M::any(state), cx));
            #[cfg(aktor_browser_threads)]
            report
                .owner
                .in_turn
                .store(false, core::sync::atomic::Ordering::Release);

            match ran {
                Ok(Poll::Ready(next)) => return Poll::Ready(Ok(next)),
                Ok(Poll::Pending) => {}
                Err(payload) => return Poll::Ready(Err(Some(payload))),
            }

            spawned.poll_serve(cx);
            if stopping.poll(cx).is_ready() {
                spawned.wake_jobs();
                continue;
            }

            ready!(inbox.receiver.poll_nudge(cx));
            if forced_now(inbox) {
                return Poll::Ready(Err(None));
            }
            drain_if_closed(inbox);
        }
    })
    .await;

    match ran {
        Ok(next) => return ControlFlow::Continue(next),
        Err(Some(payload)) => {
            report.panicked(AktorPhase::Turn, payload);
        }
        Err(None) => {
            report.cut(AktorPhase::Turn);
            report.outcome.ran_past_grace = true;
        }
    }
    ControlFlow::Break(())
}

async fn drain<M: Mail, W: Work>(
    inbox: &mut Inbox<M>,
    spawned: &mut Option<Spawned<W>>,
    report: &mut Report,
) {
    discard(report, inbox);

    let Some(spawned) = spawned else {
        return;
    };
    spawned.stop();

    let has_end = report.outcome.init == InitState::Ready;
    let kill = &report.owner.kill;
    let drained = async {
        #[cfg(not(target_family = "wasm"))]
        tokio::select! {
            biased;
            _ = inbox.admission.callbacks_done() => {}
            never = spawned.serve() => match never {},
        }

        // After a crash we can still get saves from another actor's `end`. Opening our turn wakes `force` below.
        spawned
            .drain(|admission| (!has_end || kill.can_end()) && !admission.has_jobs())
            .await;
    };

    let forced = tokio::select! {
        biased;
        _ = inbox.force.wait_for(cut) => true,
        _ = drained => false,
    };
    if !forced {
        return;
    }

    report.outcome.ran_past_grace |= !spawned.is_idle();
    #[cfg(not(target_family = "wasm"))]
    if inbox.admission.runs_callbacks() {
        let source = report.source(AktorPhase::Background);
        report.owner.kill.fail(crate::AktorFailureInput {
            tree: er_new!(source, "an on_stop callback still runs after the grace"),
            uncounted: Some(crate::Uncounted::WhileClosing),
            known: None,
        });
    }
    report.capture(AktorPhase::Drop, || spawned.cut());
}

fn record_end(report: &mut Report, ended: Ending) {
    match ended {
        Ending::Ended(Ok(Ok(()))) => {
            report.outcome.retirement = OwnerExit::Released;
        }
        Ending::Ended(Ok(Err(failure))) => {
            report.outcome.retirement = OwnerExit::Released;

            let delivery = report.failed(
                report
                    .source(AktorPhase::End)
                    .er_save("what your `end` returned", failure.report),
            );
            report.first_failure.get_or_insert(delivery);
            if let Err(panic) = failure.dropped {
                report.failed(report.source(AktorPhase::Drop).er_add(panic));
            }
        }
        Ending::Ended(Err(payload)) => {
            report.panicked(AktorPhase::End, payload);
        }
        Ending::NotStarted => {
            report.outcome.retirement = OwnerExit::EndNotStarted;
        }
        Ending::PastGrace(waiting) => {
            report.outcome.ran_past_grace = true;
            let grace = report.owner.kill.grace();
            let mut failure = er_new!(report.source(AktorPhase::End), EndTimeout { grace });
            if let Some(operation) = waiting {
                failure =
                    failure.er_save("what it waited for", crate::turn::end_timeout(operation));
            }
            report.failed(failure);
        }
    }
}

fn let_go<M: Mail, W: Work, End>(report: &mut Report, mut parts: Parts<M, W, End>) {
    report.dispose(parts.spawned.take());
    report.dispose(parts.hooks.before_each.take());
    report.dispose(parts.hooks.after_each.take());

    report.dispose(parts.end.take());
    report.dispose(parts.state.take());
    report.dispose(parts);
}

fn gone(report: &mut Report, finished: watch::Sender<bool>) {
    let admission = &report.admission;
    if let Some(receipt) = admission.lost.get().or(report.first_failure.as_ref()) {
        admission.terminal.get_or_init(|| receipt.clone());
    }
    let failed = report.went_wrong() || admission.terminal.get().is_some();

    if failed {
        finished.send_replace(true);
    }
}

fn cut(forced: &Option<Cut>) -> bool {
    forced.is_some()
}

// Whoever forces an actor nudges its queue after that, so only ask this after a nudge.
fn forced_now<M>(inbox: &mut Inbox<M>) -> bool {
    inbox.forced = inbox.force.borrow_and_update().is_some();
    inbox.forced
}

fn drain_if_closed<M>(inbox: &mut Inbox<M>) {
    if !inbox.draining && inbox.admission.is_closed() {
        close(inbox);
        inbox.draining = true;
    }
}

fn tell(ready: &mut Option<Box<dyn FnOnce(Started) + Send>>, started: Started) {
    if let Some(ready) = ready.take() {
        ready(started);
    }
}

fn close<M>(inbox: &mut Inbox<M>) {
    inbox.admission.shutdown();
    inbox.receiver.close();
}

fn discard<M: Mail>(report: &mut Report, inbox: &mut Inbox<M>) {
    close(inbox);
    // A cut call is over too, otherwise it gets the blame when `end` hangs.
    inbox.receiver.finished();

    let queued = inbox.receiver.take_queued(&report.owner);
    if inbox.forced && !queued.is_empty() {
        report.cut(AktorPhase::Runner);
        report.outcome.ran_past_grace = true;
    }

    for message in queued {
        report.capture(AktorPhase::Drop, || message.discard());
    }
}
