use super::super::*;
use super::Completion;
use crate::panic::{Caught, panics_in};
use crate::setup::intervals::{AktorLocalInterval, RunsOn, Sleep, timers};
use crate::{
    AktorFailureInput, AktorFailureSource, AktorKillSwitch, AktorPhase, OwnerOutcome,
    group::{Owned, shutdown::drop_panic, watch},
    local::{
        self, AktorLocal, Keep, LocalReady, Running,
        hooks::{CallHooks, Turn, WaitUntil},
        panic::Reported,
    },
    message::LocalFuture,
    operation::AktorOperation,
    setup::{
        closures::AktorEndCall,
        group::{Starting, awaited},
        ready::{self, started},
    },
    waker::{Payload, Quiet},
};
use alloc::rc::Rc;
use core::{
    any::Any,
    cell::Cell,
    future::{pending, poll_fn},
    ops::AsyncFnOnce,
    task::Poll,
};
use er::*;
use futures_util::FutureExt;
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

    fn panicked(&self, phase: AktorPhase, payload: Payload) {
        let source = |phase| AktorFailureSource::actor((), &self.name, self.kind, phase);

        if !payload.is::<Reported>() {
            self.kill.fail(AktorFailureInput::from_tree(er_new!(
                source(phase),
                panics_in(&payload)
            )));
        }
        drop_panic(payload, &self.kill, source(AktorPhase::Drop));
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        self.publish(OwnerOutcome {
            retirement: crate::OwnerExit::Terminated,
            init: crate::InitState::Unknown,
            ran_past_grace: false,
        });
    }
}

// Tokio suppresses panics from task destructors when dropping a LocalSet, even for tasks Tokio never polled.
struct Driver {
    future: LocalFuture<'static, Result<(), Payload>>,
    completion: Completion,
    shared: Keep,
}
impl Driver {
    fn drop_future(&mut self) {
        let future = core::mem::replace(&mut self.future, Box::pin(pending()));

        if let Err(payload) = crate::panic::catch(|| drop(future)) {
            self.completion.panicked(AktorPhase::Drop, payload);
        }
    }
}
impl Drop for Driver {
    fn drop(&mut self) {
        self.drop_future();
    }
}

type LocalLaunch<S> = Result<Starting<AktorLocal<S>, LocalReady>, StartFailure>;

pub fn launch_local<S, Start, Kind, End, CM, E>(
    setup: AktorConfigured<S, Start, Kind, End, CM>,
    mut context: AktorStartContext<crate::AktorGroup>,
    spawn: impl Fn(LocalFuture<'static, ()>),
    (sleep, wait_until): (Sleep, WaitUntil),
) -> LocalLaunch<S>
where
    S: 'static,
    Kind: AktorMode<
            Each<S> = dyn FnMut(&mut S, AktorOperation),
            Interval<S> = dyn AktorLocalInterval<S>,
        >,
    Start: AsyncFnOnce() -> Result<S, (E, String)> + 'static,
    E: 'static,
    End: AktorEndCall<S, CM> + 'static,
    End::Err: 'static,
    CM: 'static,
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
        turn,
    } = hooks;

    let (callbacks, timers) = timers(intervals, RunsOn::Runtime(sleep));
    let hooks = CallHooks {
        before_each,
        after_each,
        turn: turn.map(|run| Turn::new(run, wait_until)),
        intervals: local::hooks::Intervals::Tasks(callbacks),
    };

    let (handle, ready) = launch(
        &mut context.group,
        (name, Kind::EXECUTION),
        capacity,
        hooks.untyped(),
        local::Steps::new(start, end, local::every_call()),
        &spawn,
    )?;
    let handle = handle.typed::<S, ()>();

    for timer in timers {
        spawn(timer(&handle));
    }

    Ok(Starting::new(handle, ready))
}

fn launch(
    group: &mut crate::AktorGroup,
    (name, kind): (String, AktorExecution),
    capacity: usize,
    hooks: CallHooks<dyn Any>,
    steps: local::Steps,
    spawn: &dyn Fn(LocalFuture<'static, ()>),
) -> Result<(AktorLocal<()>, LocalReady), StartFailure> {
    let (handle, mut owner) = local::channel(capacity, crate::FailureId::producer());
    owner.hooks = hooks;
    #[cfg(aktor_browser_local)]
    {
        owner.page = true;
    }

    let handle = handle.manage_on(name.clone(), kind, group.killswitch());
    let owner = owner.running(steps);

    let (closing, closed) = watch::channel(false);
    let (cutting, cut) = watch::channel(false);
    let (completed, outcome) = oneshot::channel();
    let kill = group.killswitch();
    let label = name.clone();
    let observer = kill.clone();
    let outcome = async move {
        outcome.await.unwrap_or_else(|error| {
            observer.retirement_publisher_lost();
            observer.fail(AktorFailureInput::from_tree(er_new!(
                AktorFailureSource::Actor {
                    id: (),
                    name: label,
                    kind,
                    phase: AktorPhase::Join,
                },
                error.er(LocalOwnerErr::observer_gone)
            )));
            OwnerOutcome {
                retirement: crate::OwnerExit::StillRunning,
                init: crate::InitState::Unknown,
                ran_past_grace: false,
            }
        })
    };

    group
        .register_owner(
            crate::group::shutdown::OwnerRegistration {
                name: name.clone(),
                kind,
            },
            Box::new(LocalShutdown {
                name: name.clone(),
                kind,
                kill: kill.clone(),
                jobs: owner.completion().jobs.clone(),
                closing,
                cutting,
            }),
            #[cfg(not(target_family = "wasm"))]
            outcome,
            #[cfg(target_family = "wasm")]
            crate::group::shutdown::on_this_thread(outcome),
        )
        .er_with(|error| error.start_reason())?;

    let completion = Completion {
        name,
        kind,
        kill: kill.clone(),
        completed: Some(completed),
    };
    let (sent, initialized) = oneshot::channel();
    spawn(Box::pin(run(owner, completion, sent, (closed, cut))));

    let started = awaited(kill.clone(), wait_for_start(initialized, kill));
    Ok((handle, Box::pin(started)))
}

struct LocalShutdown {
    name: String,
    kind: AktorExecution,
    kill: AktorKillSwitch,
    jobs: alloc::sync::Arc<local::ActiveJobs>,
    closing: watch::Sender<bool>,
    cutting: watch::Sender<bool>,
}
impl LocalShutdown {
    fn source(&self, phase: AktorPhase) -> AktorFailureSource<()> {
        AktorFailureSource::actor((), &self.name, self.kind, phase)
    }
}
impl Owned for LocalShutdown {
    fn jobs(&self, name: &str) -> Vec<crate::AktorRunning> {
        self.jobs.running(name)
    }

    fn close(&self) {
        self.closing
            .send_catching(true, |payload| self.kill.driver_panicked(payload));
    }

    fn cut(&self) -> bool {
        let source = self.source(AktorPhase::Background);
        self.jobs.report_cut(&self.kill, source);
        self.cutting
            .send_catching(true, |payload| self.kill.driver_panicked(payload));
        false
    }

    fn missing_cut_report(&self) -> Option<AktorFailureInput> {
        let failure = er_new!(
            self.source(AktorPhase::Runner),
            "the local actor's thread didn't respond to cancellation in time to report the current operation"
        );
        Some(AktorFailureInput {
            uncounted: Some(crate::Uncounted::WhileClosing),
            ..AktorFailureInput::from_tree(failure)
        })
    }
}

fn run(
    owner: Running,
    completion: Completion,
    sent: oneshot::Sender<StartAnswer>,
    (closed, cut): (watch::Receiver<bool>, watch::Receiver<bool>),
) -> impl Future<Output = ()> {
    let retained = owner.completion();
    let shared = Keep::new(owner.shared());
    let kill = completion.kill.clone();
    let (name, kind) = (completion.name.clone(), completion.kind);
    let receipt = Rc::new(Cell::new(Some(sent)));
    let publishing = receipt.clone();

    let driver = owner.run(Box::new(move |result| {
        started(
            result,
            || kill.is_startup_aborted(),
            |report| kill.startup_error(name, kind, report),
            |result| {
                if let Some(sent) = publishing.take() {
                    let _ = sent.send(result);
                }
            },
        )
    }));
    let mut driver = Driver {
        future: Box::pin(Caught::new(driver)),
        completion,
        shared,
    };

    async move {
        let mut closed = Quiet::new(Box::pin(wait_for_signal(closed)));
        let mut cut = Quiet::new(Box::pin(wait_for_signal(cut)));
        let result = poll_fn(|cx| {
            if cut.poll(cx).is_ready() {
                driver.shared.cut_off();
                return Poll::Ready((&mut driver.future).now_or_never());
            }
            if closed.poll(cx).is_ready() {
                driver.shared.close();
            }

            driver.future.as_mut().poll(cx).map(Some)
        })
        .await;

        if let Some(Err(payload)) = result {
            driver.completion.panicked(AktorPhase::Runner, payload);
        }

        let report = driver.shared.outcome();
        driver.drop_future();

        if let Some(sent) = receipt.take() {
            let _ = sent.send(Err(ready::lost(&retained).await));
        }

        driver.completion.publish(report);
    }
}

async fn wait_for_signal(mut request: watch::Receiver<bool>) {
    if request.wait_for(|requested| *requested).await.is_err() {
        pending().await
    }
}

async fn wait_for_start(
    mut initialized: oneshot::Receiver<StartAnswer>,
    kill: crate::AktorKillSwitch,
) -> StartAnswer {
    let completion = crate::group::shutdown::wait_rollback(&kill);

    tokio::select! {
        biased;
        result = &mut initialized => result.er(AktorStartReason::Stopping)?,
        _ = completion => initialized.try_recv().er(AktorStartReason::Stopping)?,
    }
}
