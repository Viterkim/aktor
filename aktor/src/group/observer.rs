use super::shutdown::{contain_drop, drop_panic};
use super::*;
use crate::AktorFailureInput;
#[cfg(not(target_family = "wasm"))]
use crate::AktorProcess;
use er::*;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;

pub fn notify_observer(
    kill: AktorKillSwitch,
    observer: Option<ShutdownObserver>,
) -> CloseFuture<()> {
    Box::pin(notify(kill, observer))
}

async fn notify(kill: AktorKillSwitch, observer: Option<ShutdownObserver>) {
    if let Some(observer) = observer {
        #[cfg(not(target_family = "wasm"))]
        {
            let mut state = kill.control.lock();
            state.finished = false;
            state.callback_running = true;
        }
        let now = Instant::now();
        let budget = crate::report::callback_budget(kill.control.grace);
        let deadline = kill.deadline();

        let until = if now < deadline {
            deadline.min(shutdown_deadline(now, budget))
        } else {
            kill.callback_window_end()
        };
        deliver(&kill, observer, until).await;
    }

    #[cfg(not(target_family = "wasm"))]
    if kill.control.lock().aborting {
        super::native::terminate();
    }

    {
        let mut state = kill.control.lock();
        state.finished = true;
        #[cfg(not(target_family = "wasm"))]
        {
            state.callback_running = false;
        }
    }
    kill.publish_stopped();
}

pub async fn deliver(kill: &AktorKillSwitch, observer: ShutdownObserver, deadline: Instant) {
    let recording = kill.clone();
    #[cfg(not(target_family = "wasm"))]
    let (mut done, finished) = tokio::sync::oneshot::channel();

    let notify = async move {
        let report = recording.control.lock().freeze_report();

        let mut future = observer((*report).clone());
        let delivery = AssertUnwindSafe(&mut future).catch_unwind();

        #[cfg(not(target_family = "wasm"))]
        let result = tokio::select! {
            // Deliver the report even if the executor first polls us after the deadline.
            biased;
            result = delivery => Some(result),
            _ = done.closed() => None,
        };
        #[cfg(target_family = "wasm")]
        let result = Some(delivery.await);

        if let Some(Err(payload)) = result {
            recording.fail(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::ShutdownCallback,
                crate::panic::panic_texts(&payload)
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

        #[cfg(not(target_family = "wasm"))]
        {
            recording.control.lock().callback_running = false;
            let _ = done.send(Instant::now());
        }
    };

    #[cfg(not(target_family = "wasm"))]
    {
        let fallback = dispatch(
            kill,
            crate::AktorFailureSource::ShutdownCallback,
            Box::pin(notify),
        );

        let wait = super::shutdown::bounded(deadline, finished);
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
            Some(Ok(finished_at)) if finished_at > deadline => kill.callback_overrun(),
            Some(Ok(_)) => {}
        }

        match kill.control.process() {
            AktorProcess::End => {
                if kill.control.lock().aborting {
                    super::native::terminate();
                }

                // Leave the watchdog armed through any process exit handlers.
                super::native::exit(kill).await;
            }
            AktorProcess::KeepRunning => {}
        }
    }
    #[cfg(target_family = "wasm")]
    {
        kill.control.lock().freeze_report();
        if super::shutdown::bounded(deadline, notify).await.is_none() || Instant::now() > deadline {
            kill.callback_overrun();
        }
    }
}

#[cfg(not(target_family = "wasm"))]
pub fn dispatch(
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
    future: CloseFuture<()>,
) -> Option<CloseFuture<()>> {
    let worker = match callback_worker() {
        Ok(worker) => worker,
        Err(error) => {
            kill.fail(AktorFailureInput::from_tree(er_new!(source, error)));
            return Some(future);
        }
    };
    match worker.send(future) {
        Ok(()) => None,
        Err(error) => {
            kill.fail(AktorFailureInput::from_tree(er_new!(
                source,
                "Shutdown notification worker exited"
            )));
            Some(error.0)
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

    #[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
    let runtime = super::shared::runtime().er(())?;

    // Only the caller that took this worker out of IDLE can send to it.
    let (sender, mut inbox) = tokio::sync::mpsc::unbounded_channel();
    let worker = sender.clone();
    crate::impls::spawn_thread(
        "aktor shutdown notification",
        Box::new(move || {
            while let Some(future) = inbox.blocking_recv() {
                #[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
                runtime.block_on(future);
                #[cfg(not(any(feature = "tokio", feature = "wasm_browser_workers")))]
                crate::executor::block_on(future);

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

impl AktorKillSwitch {
    fn callback_overrun(&self) {
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::ShutdownCallback,
            "Shutdown callback exceeded its deadline"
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
        let observer = Box::new(move |report: AktorShutdownReport| -> CloseFuture<()> {
            Box::pin(async move { sent.send(report).unwrap() })
        });
        crate::executor::FAIL_SPAWN
            .with(|setting| setting.set(Some("aktor shutdown notification")));
        let deadline = Instant::now() + Duration::from_secs(1);
        crate::executor::block_on(deliver(&kill, observer, deadline));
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
