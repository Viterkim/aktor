use super::shutdown::{contain_drop, drop_panic};
use super::*;
#[cfg(not(target_family = "wasm"))]
use crate::AktorProcess;
use crate::{AktorFailureInput, panic::Caught};
use er::*;

pub fn notify_observer(kill: AktorKillSwitch, observer: Option<OnClose>) -> Telling {
    Box::pin(notify(kill, observer))
}

async fn notify(kill: AktorKillSwitch, observer: Option<OnClose>) {
    // When the caller took the start error it took the hook too.
    let has_observer = observer.is_some();
    let mut told = 0;
    let mut tell_after_quit = || {
        if has_observer {
            let report = kill.control.lock().snapshot();
            for failure in report.after_quit().skip(told) {
                kill.tell(failure);
                told += 1;
            }
        }
    };

    tell_after_quit();
    if !kill.told_everything().await {
        kill.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::GroupDriver,
            "`on_failure` still ran when the grace was over"
        )));
    }
    tell_after_quit();

    match observer {
        Some(OnClose::Tells(observer)) => {
            #[cfg(not(target_family = "wasm"))]
            {
                let mut state = kill.control.lock();
                state.finished = false;
                state.callback_running = true;
            }
            let window = crate::report::callback_window(kill.control.grace);
            kill.move_deadline(shutdown_deadline(Instant::now(), window));
            deliver(&kill, observer).await;
        }
        Some(OnClose::ToApp) => {
            let report = kill.control.lock().freeze_report();
            super::shutdown::contain(
                || kill.closed_to_app((*report).clone()),
                &kill,
                crate::AktorFailureSource::ShutdownCallback,
            );
        }
        None => {}
    }

    tell_after_quit();
    #[cfg(not(target_family = "wasm"))]
    match kill.control.process() {
        // Leave the watchdog armed through any process exit handlers.
        AktorProcess::Exit => super::native::exit(&kill).await,
        AktorProcess::KeepRunning => {}
    }

    // The callback can have dropped the last handle of something that broke, so wait for `on_failure` once more.
    kill.told_everything().await;
    kill.lets_go();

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

pub async fn deliver(kill: &AktorKillSwitch, observer: ShutdownObserver) {
    let grace = crate::report::callback_time(kill.control.grace);
    let recording = kill.clone();
    #[cfg(not(target_family = "wasm"))]
    let (mut done, finished) = tokio::sync::oneshot::channel();
    // The thread can take a moment to start, and that isn't the callback's time.
    #[cfg(not(target_family = "wasm"))]
    let (beginning, begun) = tokio::sync::oneshot::channel();

    let notify = async move {
        #[cfg(not(target_family = "wasm"))]
        let began = Instant::now();
        #[cfg(not(target_family = "wasm"))]
        {
            let window = crate::report::callback_window(recording.control.grace);
            recording.push_deadline(shutdown_deadline(began, window));
            recording.control.lock().told_on = Some(std::thread::current().id());
            let _ = beginning.send(began);
        }
        let report = recording.control.lock().freeze_report();

        let mut future = observer((*report).clone());
        let delivery = Caught::new(&mut future);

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

        #[cfg(not(target_family = "wasm"))]
        {
            recording.control.lock().callback_running = false;
            let _ = done.send(began.elapsed());
        }
    };

    #[cfg(not(target_family = "wasm"))]
    {
        // On a busy machine the thread loses a few ms before and after the callback, that's not the callback's fault.
        let limit = grace.saturating_add(crate::report::reserve(grace));
        let fallback = dispatch(
            kill,
            crate::AktorFailureSource::ShutdownCallback,
            Box::pin(notify),
        );

        let wait = async {
            let began = begun.await.unwrap_or_else(|_| Instant::now());
            super::shutdown::bounded(shutdown_deadline(began, limit), finished).await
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
            Some(Ok(took)) if took > limit => kill.callback_overrun(),
            Some(Ok(_)) => {}
        }
    }
    #[cfg(target_family = "wasm")]
    {
        kill.control.lock().freeze_report();
        let deadline = shutdown_deadline(Instant::now(), grace);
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

    #[cfg(aktor_tokio)]
    let runtime = super::shared::runtime().er(())?;

    // Only the caller that took this worker out of IDLE can send to it.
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
        self.fail(AktorFailureInput::from_tree(er_new!(
            crate::AktorFailureSource::ShutdownCallback,
            ShutdownCallbackTooSlow {
                limit: self.control.grace,
            }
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
