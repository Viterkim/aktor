use super::*;
use crate::{
    AktorFailureSource, AktorKillSwitch, AktorOutput,
    group::shutdown::contain_drop,
    panic::{poll_caught, resume},
    report::{application_error, startup},
    setup::runner::AktorRunner,
    types::output::{ReturnedErr, returned},
};
use alloc::boxed::Box;
use core::{future::poll_fn, panic::Location, pin::pin, task::Poll};

/// Call `run(&app)` and close the app with its result.
///
/// You can use `?` in `run`. Aktor waits for shutdown even when `run` returns an error.
/// When the app closes first, like on Ctrl+C or after an actor crashed, aktor drops `run` and gives you the report.
/// With `AktorProcess::Exit` the process exits after `on_close` and this never returns.
///
/// A panic in `run` fails the close. With `KeepRunning` the panic resumes after shutdown.
/// Dropping the future requests a close without waiting, even before the first poll.
///
/// For more arguments pass `async |app| run(app, config).await`.
#[track_caller]
#[must_use = "dropping this future closes the app without running anything"]
pub fn aktor_run<Run, Out, Form>(
    app: AktorApp,
    run: Run,
) -> impl Future<Output = AktorClosed> + use<Run, Out, Form>
where
    Run: AsyncFnOnce(&AktorApp) -> Out,
    Out: AktorOutput<Form>,
{
    let caller = Location::caller();
    let app = CloseOnDrop(app);

    async move {
        let app = &app.0;
        let mut running = pin!(race(&app.app, async { returned(run(app).await).map(drop) }));

        let (closing, panic) = poll_fn(|cx| {
            let _poll = app.app.polling_run();

            let ended = core::task::ready!(running.as_mut().poll(cx));
            Poll::Ready(match ended {
                None | Some(Ok(Ok(()))) => (app.close_now(), None),
                Some(Ok(Err(failed))) => (app.close_failed(Ok(failed), caller), None),
                Some(Err(payload)) => (app.close_panicked(&payload, caller), Some(payload)),
            })
        })
        .await;

        let closed = closing.await;
        if let Some(payload) = panic {
            resume(payload)
        }

        closed
    }
}

struct CloseOnDrop(AktorApp);
impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        drop(self.0.close_now());
    }
}

/// Start several actors with `boot(&runner)`. You get the runner back with the value from `boot`.
///
/// If `boot` fails or the runner closes early, aktor closes the runner and waits
/// up to the shutdown deadline. The report includes both startup and cleanup errors.
///
/// A panic in `boot` resumes after shutdown. Dropping the future, polled or not, drops the runner,
/// which waits only if you chose `AktorAtDrop::Wait`.
///
/// For one actor use [`aktor_start`](crate::aktor_start).
#[must_use = "dropping this future closes the runner"]
pub async fn aktor_start_all<Boot, Out, Form>(
    runner: AktorRunner,
    boot: Boot,
) -> StartResult<AktorRunner<Out::Value>, Out::Err>
where
    Boot: AsyncFnOnce(&AktorRunner) -> Out,
    Out: AktorOutput<Form>,
{
    let kill = runner.kill().clone();
    // While we're here the errors go to our caller and not to the app.
    let reserved = kill.reserve_runner_report();

    let app = kill.app();
    let ended = if app.is_stopping() {
        contain_drop(boot, &kill, AktorFailureSource::GroupDriver);
        None
    } else {
        race(&kill, async { returned(boot(&runner).await) }).await
    };
    let closing = kill.is_stopping() || app.is_stopping();

    let failed = match ended {
        Some(Ok(Ok(value))) if !closing => {
            if !reserved {
                kill.runner_dropped();
            }
            return Ok(runner.with_value(value));
        }
        Some(Ok(Ok(value))) => {
            contain_drop(value, &kill, AktorFailureSource::GroupDriver);
            None
        }
        Some(Ok(Err(failed))) => Some(failed),
        Some(Err(payload)) => {
            kill.stop_with(crate::StopCause::Requested);
            kill.completion().await;
            resume(payload)
        }
        None => None,
    };

    kill.stop_with(crate::StopCause::Requested);
    let crashed = !kill.was_stopped();
    let report = kill.wait_until_closed().await;
    kill.take_runner_report();

    Err(match failed {
        Some(ReturnedErr {
            error,
            report: text,
            only_stops,
        }) => {
            let error = if crashed {
                AktorStartError::Crashed
            } else if closing && only_stops {
                AktorStartError::Stopped
            } else {
                AktorStartError::Failed(error)
            };
            (error, application_error(report, text))
        }
        None if crashed => (AktorStartError::Crashed, startup(report)),
        None => (AktorStartError::Stopped, startup(report)),
    })
}

/// `end` can be waiting for something the future owns, so drop it as soon as shutdown starts.
async fn race<T>(
    kill: &AktorKillSwitch,
    function: impl Future<Output = T>,
) -> Option<std::thread::Result<T>> {
    let mut function = Box::pin(function);
    let mut stopping = pin!(kill.wait_stopping());

    let ended = poll_fn(|cx| {
        if kill.is_stopping() || stopping.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        poll_caught(function.as_mut(), cx).map(Some)
    })
    .await;

    contain_drop(function, kill, AktorFailureSource::GroupDriver);
    ended
}
