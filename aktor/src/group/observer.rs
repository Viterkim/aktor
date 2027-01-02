use super::shutdown::{contain_drop, drop_panic};
use super::*;
#[cfg(not(target_family = "wasm"))]
use crate::AktorProcess;
use crate::{AktorFailureInput, panic::Caught};
use er::*;

pub fn notify_observer(kill: AktorKillSwitch, observer: Option<OnClose>) -> CallbackFuture {
    Box::pin(notify(kill, observer))
}

async fn notify(kill: AktorKillSwitch, observer: Option<OnClose>) {
    if !kill.flush_failures().await {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            "timed out waiting for pending or running `on_failure` callbacks"
        )));
    }

    match observer {
        Some(OnClose::Callback(observer)) => {
            {
                let mut state = kill.control.lock();
                state.finished = false;
                state.callback_running = true;
            }
            deliver(&kill, observer).await;
        }
        Some(OnClose::ToApp) => {
            let report = kill.control.lock().freeze_report();
            super::shutdown::contain(
                || kill.report_runner_close((*report).clone()),
                &kill,
                crate::AktorFailureSource::ShutdownCallback,
            );
        }
        None => {}
    }

    #[cfg(not(target_family = "wasm"))]
    match kill.control.process() {
        AktorProcess::Exit => super::native::exit(&kill).await,
        AktorProcess::KeepRunning => {}
    }

    // `on_close` can trigger another `on_failure` by dropping the last handle to a failed task.
    kill.flush_failures().await;
    kill.close_failure_queue();

    {
        let mut state = kill.control.lock();
        state.finished = true;
        state.callback_running = false;
    }
    kill.publish_stopped();
}

async fn deliver(kill: &AktorKillSwitch, observer: ShutdownObserver) {
    let grace = kill.grace().map(crate::report::callback_time);
    let recording = kill.clone();
    #[cfg(not(target_family = "wasm"))]
    let (mut done, finished) = tokio::sync::oneshot::channel();
    #[cfg(not(target_family = "wasm"))]
    let (started, start_time) = tokio::sync::oneshot::channel();

    let notify = async move {
        #[cfg(not(target_family = "wasm"))]
        let start = Instant::now();
        #[cfg(not(target_family = "wasm"))]
        {
            recording.control.lock().callback_thread = Some(std::thread::current().id());
            let _ = started.send(start);
        }
        let report = recording.control.lock().freeze_report();

        let mut future = observer((*report).clone());
        let delivery = Caught::new(&mut future);

        #[cfg(not(target_family = "wasm"))]
        let result = tokio::select! {
            // Poll the callback at least once, including on timeout.
            biased;
            result = delivery => Some(result),
            _ = done.closed() => None,
        };
        #[cfg(target_family = "wasm")]
        let result = Some(delivery.await);

        if let Some(Err(payload)) = result {
            recording.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::ShutdownCallback,
                crate::panic::panics_in(&payload)
            )));
            drop_panic(
                payload,
                &recording,
                crate::AktorFailureSource::ShutdownCallback,
            );
        }
        contain_drop(
            future,
            &recording,
            crate::AktorFailureSource::ShutdownCallback,
        );

        recording.control.lock().callback_running = false;
        #[cfg(not(target_family = "wasm"))]
        let _ = done.send(start.elapsed());
    };

    #[cfg(not(target_family = "wasm"))]
    {
        let fallback = dispatch_or_fail(
            kill,
            crate::AktorFailureSource::ShutdownCallback,
            Box::pin(notify),
        );

        let wait = async {
            let start = start_time.await.unwrap_or_else(|_| Instant::now());
            let deadline = grace.map(|limit| shutdown_deadline(start, limit));
            super::shutdown::wait_until(deadline, finished).await
        };
        let result = match fallback {
            Some(notification) => futures_util::future::join(notification, wait).await.1,
            None => wait.await,
        };

        kill.control.lock().freeze_report();
        match result {
            Some(Err(error)) => {
                let cause = er_new!(error);
                kill.fail(AktorFailureInput::from_tree(
                    er_new!(
                        crate::AktorFailureSource::ShutdownCallback,
                        "Shutdown callback dispatcher exited before completion"
                    )
                    .er_add([cause]),
                ));
            }
            None => kill.callback_overrun(),
            Some(Ok(elapsed)) if grace.is_some_and(|limit| elapsed > limit) => {
                kill.callback_overrun()
            }
            Some(Ok(_)) => {}
        }
    }
    #[cfg(target_family = "wasm")]
    {
        kill.control.lock().freeze_report();
        let deadline = grace.map(|grace| shutdown_deadline(Instant::now(), grace));
        if super::shutdown::wait_until(deadline, notify)
            .await
            .is_none()
            || deadline.is_some_and(|deadline| Instant::now() > deadline)
        {
            kill.callback_overrun();
        }
    }
}

#[cfg(not(target_family = "wasm"))]
pub fn dispatch_or_fail(
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
    future: CloseFuture<()>,
) -> Option<CloseFuture<()>> {
    let (failure, future) = dispatch_callback(source, future)?;
    kill.fail(failure);
    Some(future)
}

#[cfg(not(target_family = "wasm"))]
pub fn dispatch_callback(
    source: crate::AktorFailureSource<()>,
    future: CloseFuture<()>,
) -> Option<(AktorFailureInput, CloseFuture<()>)> {
    let worker = match callback_worker() {
        Ok(worker) => worker,
        Err(error) => {
            let failure = AktorFailureInput::from_tree(er_new!(source, error));
            return Some((failure, future));
        }
    };

    match worker.send(future) {
        Ok(()) => None,
        Err(error) => {
            let failure = er_new!(source, "Shutdown notification worker exited");
            Some((AktorFailureInput::from_tree(failure), error.0))
        }
    }
}

#[cfg(not(target_family = "wasm"))]
type CallbackWorker = tokio::sync::mpsc::UnboundedSender<CloseFuture<()>>;

#[cfg(not(target_family = "wasm"))]
#[derive(Er)]
pub struct DispatchObserverErr;
#[cfg(not(target_family = "wasm"))]
fn callback_worker() -> ErResult<CallbackWorker, DispatchObserverErr> {
    static IDLE: Mutex<Option<CallbackWorker>> = Mutex::new(None);

    #[cfg(test)]
    crate::executor::check_spawn("aktor shutdown notification").er(())?;
    if let Some(worker) = IDLE.lock().take() {
        return Ok(worker);
    }

    #[cfg(aktor_tokio)]
    let runtime = super::shared::runtime().er(())?;

    let (sender, mut inbox) = tokio::sync::mpsc::unbounded_channel();
    let worker = sender.clone();
    crate::impls::spawn_thread(
        "aktor shutdown notification",
        Box::new(move || {
            while let Some(future) = inbox.blocking_recv() {
                #[cfg(aktor_tokio)]
                runtime.block_on(future);
                #[cfg(not(aktor_tokio))]
                crate::executor::aktor_block_on(future);

                let mut idle = IDLE.lock();
                if idle.is_some() {
                    return;
                }
                *idle = Some(worker.clone());
            }
        }),
    )
    .er(())?;

    Ok(sender)
}

#[derive(Er)]
struct ShutdownCallbackTooSlow {
    limit: Duration,
}
impl AktorKillSwitch {
    fn callback_overrun(&self) {
        let Some(limit) = self.grace().map(crate::report::callback_time) else {
            return;
        };
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::ShutdownCallback,
            ShutdownCallbackTooSlow { limit }
        )));
    }
}

#[cfg(all(test, aktor_dedicated))]
mod tests {
    use super::*;

    #[test]
    fn launch_failure_reaches_callback() -> ErTest {
        let group = AktorGroup::with_grace(Duration::from_secs(1));
        let kill = group.killswitch();
        let (sent, received) = std::sync::mpsc::channel();
        let observer = Box::new(move |report: CloseRecord| -> CloseFuture<()> {
            Box::pin(async move { sent.send(report).unwrap() })
        });

        crate::executor::FAIL_SPAWN
            .with(|setting| setting.set(Some("aktor shutdown notification")));
        crate::executor::aktor_block_on(deliver(&kill, observer));
        crate::executor::FAIL_SPAWN.with(|setting| setting.set(None));

        let report = received.recv_timeout(Duration::from_secs(1))?.to_string();
        assert_eq!(
            report.matches("injected scheduling failure").count(),
            1,
            "{report}"
        );
        Ok(())
    }
}
