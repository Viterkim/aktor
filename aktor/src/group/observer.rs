use super::shutdown::contain_drop;
use super::*;
use er::*;
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;

pub async fn notify_observer(kill: &AktorKillSwitch, observer: Option<ShutdownObserver>) {
    if let Some(observer) = observer {
        deliver(kill, observer).await;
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

pub async fn deliver(kill: &AktorKillSwitch, observer: ShutdownObserver) {
    let deadline = kill.deadline().min(shutdown_deadline(
        Instant::now(),
        crate::report::callback_budget(kill.control.grace),
    ));
    let recording = kill.clone();
    #[cfg(not(target_family = "wasm"))]
    let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();

    let notify = async move {
        let report = recording.control.lock().freeze_report();
        let mut future = Box::pin(async move { observer((*report).clone()).await });
        let delivery = AssertUnwindSafe(&mut future).catch_unwind();
        #[cfg(not(target_family = "wasm"))]
        let result = tokio::select! {
            // Deliver the report even if the executor first polls us after the deadline.
            biased;
            result = delivery => Some(result),
            _ = cancelled => None,
        };
        #[cfg(target_family = "wasm")]
        let result = Some(delivery.await);

        if let Some(Err(payload)) = result {
            recording.fail(
                er_new!(
                    crate::AktorFailureSource::ShutdownCallback,
                    crate::panic::panic_tree(&payload)
                )
                .into(),
            );
            contain_drop(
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
    };
    #[cfg(not(target_family = "wasm"))]
    {
        let (done, finished) = tokio::sync::oneshot::channel();
        let fallback = dispatch(
            kill,
            crate::AktorFailureSource::ShutdownCallback,
            async move {
                notify.await;
                // The shutdown driver may already have reached its deadline.
                let _ = done.send(Instant::now());
            },
        );

        let wait = async {
            let result = kill.bounded(deadline, finished).await;
            drop(cancel);
            result
        };
        let result = match fallback {
            Some(notification) => futures_util::future::join(notification, wait).await.1,
            None => wait.await,
        };

        kill.control.lock().freeze_report();
        match result {
            Some(Err(error)) => {
                let cause = er_new!(error);
                kill.fail(
                    er_new!(
                        crate::AktorFailureSource::ShutdownCallback,
                        "Shutdown callback dispatcher exited before completion"
                    )
                    .er_add([cause])
                    .into(),
                );
            }
            None => kill.callback_overrun(),
            Some(Ok(finished_at)) if finished_at > deadline => kill.callback_overrun(),
            Some(Ok(_)) => {}
        }
    }
    #[cfg(target_family = "wasm")]
    {
        kill.control.lock().freeze_report();
        if kill.bounded(deadline, notify).await.is_none() || Instant::now() > deadline {
            kill.callback_overrun();
        }
    }
}

#[cfg(not(target_family = "wasm"))]
pub fn dispatch<F: Future<Output = ()> + Send + 'static>(
    kill: &AktorKillSwitch,
    source: crate::AktorFailureSource<()>,
    future: F,
) -> Option<CloseFuture<()>> {
    let future: CloseFuture<()> = Box::pin(future);
    let worker = match callback_worker() {
        Ok(worker) => worker,
        Err(error) => {
            kill.fail(er_new!(source, error).into());
            return Some(future);
        }
    };
    match worker.send(future) {
        Ok(()) => None,
        Err(error) => {
            kill.fail(er_new!(source, "Shutdown notification worker exited").into());
            Some(error.0)
        }
    }
}

#[cfg(not(target_family = "wasm"))]
type CallbackWorker = std::sync::mpsc::SyncSender<CloseFuture<()>>;

#[cfg(not(target_family = "wasm"))]
#[derive(Er)]
pub struct DispatchObserverErr;
#[cfg(not(target_family = "wasm"))]
fn callback_worker() -> ErResult<CallbackWorker, DispatchObserverErr> {
    static IDLE: std::sync::Mutex<Option<CallbackWorker>> = std::sync::Mutex::new(None);

    #[cfg(test)]
    crate::executor::check_spawn("aktor shutdown notification").er(())?;
    if let Some(worker) = IDLE
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .take()
    {
        return Ok(worker);
    }

    #[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
    let runtime = super::shared::runtime().er(())?;

    let (sender, inbox) = std::sync::mpsc::sync_channel(1);
    let worker = sender.clone();
    std::thread::Builder::new()
        .name("aktor shutdown notification".into())
        .spawn(move || {
            while let Ok(future) = inbox.recv() {
                #[cfg(any(feature = "tokio", feature = "wasm_browser_workers"))]
                runtime.block_on(future);
                #[cfg(not(any(feature = "tokio", feature = "wasm_browser_workers")))]
                crate::executor::block_on(future);

                let mut idle = IDLE.lock().unwrap_or_else(|error| error.into_inner());
                if idle.is_some() {
                    return;
                }
                *idle = Some(worker.clone());
            }
        })
        .er(())?;

    Ok(sender)
}

impl AktorKillSwitch {
    fn callback_overrun(&self) {
        self.fail(
            er_new!(
                crate::AktorFailureSource::ShutdownCallback,
                "Shutdown callback exceeded its deadline"
            )
            .into(),
        );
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
        crate::executor::block_on(deliver(&kill, observer));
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
