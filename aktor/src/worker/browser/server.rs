use super::*;
use crate::{
    local::hooks::CallHooks,
    operation::AktorOperation,
    setup::{AktorIntervalLogic, closures::AktorEndCall},
    stopping::{LocalStop, StopFlag, WORKER},
    turn::{Turn, end_timeout},
};
use core::time::Duration;
use tokio::sync::mpsc;
use wasm_bindgen::{JsCast, JsValue, prelude::wasm_bindgen};
use web_sys::DedicatedWorkerGlobalScope;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = reportError)]
    fn report_error(error: &js_sys::Error);
}

type Call = (u64, std::borrow::Cow<'static, str>, Payload<'static>);

struct Handler {
    receiver: mpsc::Receiver<Call>,
    stopped: watch::Receiver<Option<u128>>,
    stop: Arc<LocalStop>,
    buffers: Rc<Buffers>,
    scope: DedicatedWorkerGlobalScope,
    _callback: Closure<dyn FnMut(MessageEvent)>,
}
impl Drop for Handler {
    fn drop(&mut self) {
        self.scope.set_onmessage(None);
    }
}

#[derive(Er)]
pub(super) struct RespondErr {
    pub(super) cause: WorkerCause,
    #[er(default)]
    exception: Option<JsData>,
}
pub(super) fn respond(
    scope: &DedicatedWorkerGlobalScope,
    output: Outgoing,
) -> ErResult<(), RespondErr> {
    respond_with(scope, &output, None)
}

fn respond_with(
    scope: &DedicatedWorkerGlobalScope,
    output: &Outgoing,
    buffers: Option<&Buffers>,
) -> ErResult<(), RespondErr> {
    let buffer =
        buffer::outgoing(output, buffers).er_with(|err| RespondErr::new(err.cause(), None))?;
    let sent = if !buffer::transfer(&buffer) {
        scope.post_message(&buffer)
    } else {
        let transfers = js_sys::Array::new();

        transfers.push(&buffer);
        scope.post_message_with_transfer(&buffer, &transfers)
    };

    sent.er_val(|exception| RespondErr {
        cause: WorkerCause::Transport,
        exception: Some(exception.into()),
    })
}

pub(super) fn response_failure(tree: ErTree<RespondErr>) -> WireFailure {
    WireFailure::from_tree(tree.er_with(|err| WorkerError::new(err.cause.clone())))
}

fn answer(
    scope: &DedicatedWorkerGlobalScope,
    id: u64,
    output: Result<Vec<u8>, WireFailure>,
    buffers: &Buffers,
) -> Result<(), WireFailure> {
    let message = Outgoing::Answer { id, output };
    if let Err(post) = respond_with(scope, &message, Some(buffers)) {
        let post = match message {
            Outgoing::Answer {
                output: Err(failure),
                ..
            } => post.er_save("worker", failure.report),
            _ => post,
        };
        return Err(response_failure(post));
    }
    Ok(())
}

#[derive(Er)]
pub struct ScopeErr {
    exception: JsData,
}
pub fn scope() -> ErResult<DedicatedWorkerGlobalScope, ScopeErr> {
    JsValue::from(js_sys::global())
        .dyn_into::<DedicatedWorkerGlobalScope>()
        .er_val(|value| ScopeErr {
            exception: value.into(),
        })
}

#[derive(Er)]
pub(super) struct SendNoticeErr {
    notice: &'static str,
    cause: WorkerCause,
}
pub(super) fn send_start_failure(
    scope: &DedicatedWorkerGlobalScope,
    failure: Outgoing,
    release: impl FnOnce(),
) -> ErResult<(), SendNoticeErr> {
    respond(scope, failure)
        .er_with(|error| SendNoticeErr::new("startup failure", error.cause.clone()))?;
    release();
    setup_retired(scope).er_with(|error| SendNoticeErr::new("retirement", error.cause.clone()))
}

pub fn setup_retired(scope: &DedicatedWorkerGlobalScope) -> ErResult<(), RespondErr> {
    if let Ok(stop) = WORKER.try_get() {
        stop.stop_worker();
    }

    respond(scope, Outgoing::SetupRetired)?;
    close_after_bootstrap(scope.clone());
    Ok(())
}

fn close_after_bootstrap(scope: DedicatedWorkerGlobalScope) {
    // Let the bootstrap receive the serve result before closing the worker's event loop.
    wasm_bindgen_futures::spawn_local(async move {
        crate::slot::yield_now().await;
        scope.close();
    });
}

pub(super) fn log_error(report: &str) {
    report_error(&js_sys::Error::new(report));
}

#[derive(Er)]
pub(super) enum ReportErr {
    Scope,
    Send(WorkerCause),
}
pub(super) fn report_to_page(message: Outgoing) -> ErResult<(), ReportErr> {
    let scope = scope().er(ReportErr::scope)?;
    let exit = match &message {
        Outgoing::Panic { exit, .. } => *exit,
        _ => ScriptExit::Running,
    };
    let result = respond(&scope, message).er_with(|err| ReportErr::send(err.cause.clone()));

    match exit {
        ScriptExit::Running => {}
        // The trap leaves the executor's task borrowed.
        ScriptExit::Aborted => scope.close(),
    }
    result
}
pub struct WorkerInterval<S> {
    pub every: Duration,
    pub run: Box<dyn AktorIntervalLogic<S>>,
}

pub struct ServerSetup {
    pub(super) scope: DedicatedWorkerGlobalScope,
    pub(super) options: AktorWorkerOptions,
    pub(super) registry: registry::Registry,
}

struct EndFailure {
    error: WireFailure,
    sent: bool,
}

impl EndFailure {
    fn post(mut error: WireFailure) -> Self {
        let sent = match report_to_page(Outgoing::EndReturned(error.clone())) {
            Ok(()) => true,
            Err(post) => {
                error.report = crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup)
                    .er_save("worker", &error.report)
                    .er_add(post)
                    .er_report();
                false
            }
        };
        Self { error, sent }
    }
}

async fn turn<F: Future>(
    drain: &StopFlag,
    stopped: &watch::Receiver<Option<u128>>,
    call: F,
) -> Option<F::Output> {
    let mut call = core::pin::pin!(call);
    let mut changed = core::pin::pin!(drain.stopped());
    let mut closing = false;
    let mut lost = Turn::default();

    let run = core::future::poll_fn(|cx| {
        if !closing {
            closing = changed.as_mut().poll(cx).is_ready();
        }

        crate::turn::poll_turn(cx, call.as_mut(), &mut lost, || closing)
    });

    tokio::select! {
        biased;
        _ = wait_for_cut(stopped.clone()) => None,
        output = run => output,
    }
}

async fn wait_for_cut(mut stopped: watch::Receiver<Option<u128>>) {
    loop {
        let deadline = *stopped.borrow_and_update();
        if let Some(deadline) = deadline {
            let now = crate::group::Instant::now();
            let remaining = deadline.saturating_sub(now.as_nanos());
            let remaining = Duration::from_nanos(u64::try_from(remaining).unwrap_or(u64::MAX));
            let wait = crate::group::shutdown::sleep_until(crate::group::shutdown_deadline(
                now, remaining,
            ));

            tokio::select! {
                _ = wait => return,
                changed = stopped.changed() => if changed.is_err() { return; },
            }
        } else if stopped.changed().await.is_err() {
            return;
        }
    }
}

fn deadline_passed(stopped: &watch::Receiver<Option<u128>>) -> bool {
    stopped
        .borrow()
        .is_some_and(|deadline| crate::group::Instant::now().as_nanos() >= deadline)
}

pub(super) async fn serve_logic<S: 'static, End, Mode>(
    mut state: S,
    payload: Result<Vec<u8>, WireFailure>,
    cleanup: End,
    setup: ServerSetup,
    mut hooks: CallHooks<S>,
    mut intervals: Vec<WorkerInterval<S>>,
) -> Result<(), WireFailure>
where
    End: AktorEndCall<S, Mode>,
{
    let ServerSetup {
        scope,
        options,
        registry,
    } = setup;
    let mut handler = Handler::listen(scope, options);
    let failure = handler
        .serve(&mut state, &mut hooks, &mut intervals, &registry, payload)
        .await;

    let cleanup_expired = |message: String| EndFailure {
        error: WireFailure::from_tree(er_new!(WorkerError::new(WorkerCause::Cleanup), message)),
        sent: false,
    };
    let (cleaned, cut) = if deadline_passed(&handler.stopped) {
        drop((cleanup, state));
        (
            Err(cleanup_expired(
                "Shutdown deadline passed before worker cleanup started".into(),
            )),
            true,
        )
    } else {
        let mut turn = Turn::default();
        let mut cleanup = core::pin::pin!(cleanup.run_typed(state));
        let mut reported = None;
        let run = core::future::poll_fn(|cx| {
            let output = turn.poll_end(cx, cleanup.as_mut());
            let waiting = turn.waiting().filter(|_| output.is_pending());
            let key = waiting.map(|call| (call.name, call.caller));

            if key != reported
                && report_to_page(Outgoing::EndWaiting(waiting.map(end_timeout))).is_ok()
            {
                reported = key;
            }

            output
        });

        tokio::select! {
            biased;
            _ = wait_for_cut(handler.stopped.clone()) => {
                let message = turn.waiting().map(end_timeout)
                    .unwrap_or_else(|| "Worker cleanup exceeded its deadline".into());
                (Err(cleanup_expired(message)), true)
            },
            output = run => match output {
                Ok(()) => (Ok(()), false),
                Err((data, report)) => {
                    let failure = EndFailure::post(WireFailure::cleanup(report));
                    drop(data);
                    (Err(failure), false)
                }
            },
        }
    };

    drop((hooks, intervals));
    handler.buffers.clear();
    handler.retire(failure, cleaned, cut)
}

impl Handler {
    fn listen(scope: DedicatedWorkerGlobalScope, options: AktorWorkerOptions) -> Self {
        let (sender, receiver) = mpsc::channel(options.max_outstanding_calls);
        let (stopping, stopped) = watch::channel(None);
        let stop = WORKER.get();
        let draining = stop.clone();
        let mut closing = false;
        let replies = scope.clone();
        let buffers = Rc::new(Buffers::new(options.max_outstanding_bytes));
        let received = buffers.clone();

        let callback = Closure::new(move |event: MessageEvent| {
            let (input, bytes, buffer) = match read_frame(event, Incoming::payload) {
                Ok(frame) => frame,
                Err(error) => {
                    let cause = error.top.cause();
                    fatal(WireFailure::from_tree(
                        error.er(|| WorkerError::<()>::new(cause)),
                    ))
                }
            };

            match input {
                Incoming::Closing => draining.stop_worker(),
                Incoming::Shutdown { deadline_ns } => {
                    closing = true;
                    stopping.send_replace(Some(deadline_ns));
                    draining.stop_worker();
                }

                Incoming::Call { id, operation, .. } => {
                    received.retain(buffer);
                    let result = if closing {
                        Err(WireFailure::new(WorkerCause::Closed))
                    } else {
                        match sender.try_send((id, operation, bytes)) {
                            Ok(()) => Ok(()),
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                Err(WireFailure::new(WorkerCause::Full))
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                Err(WireFailure::new(WorkerCause::Closed))
                            }
                        }
                    };

                    if let Err(error) = result
                        && let Err(failure) = answer(&replies, id, Err(error), &received)
                    {
                        fatal(failure);
                    }
                }
                Incoming::Initialize { .. } => fatal(WireFailure::new(WorkerCause::Protocol)),
            }
        });

        scope.set_onmessage(Some(callback.as_ref().unchecked_ref()));

        Self {
            receiver,
            stopped,
            stop,
            buffers,
            scope,
            _callback: callback,
        }
    }

    async fn serve<S: 'static>(
        &mut self,
        state: &mut S,
        hooks: &mut CallHooks<S>,
        intervals: &mut [WorkerInterval<S>],
        registry: &registry::Registry,
        payload: Result<Vec<u8>, WireFailure>,
    ) -> Option<WireFailure> {
        let Handler {
            receiver,
            stopped,
            stop,
            buffers,
            scope: replies,
            ..
        } = self;

        let (announcement, mut failure) = match payload {
            Ok(payload) => (Outgoing::Ready { payload }, None),
            Err(error) => (Outgoing::ReadyFailed(error.clone()), Some(error)),
        };
        let await_shutdown = match respond(replies, announcement) {
            Ok(()) => failure.is_some(),
            Err(post) => {
                let post = match failure {
                    Some(error) => post.er_save("worker", error.report),
                    None => post,
                };
                failure = Some(response_failure(post));
                false
            }
        };

        let mut closing = false;
        let mut next: Vec<_> = intervals
            .iter()
            .map(|interval| {
                crate::group::shutdown_deadline(crate::group::Instant::now(), interval.every)
            })
            .collect();

        let mut intervals_stopped = false;
        let interval_wait = wait_interval(&next);
        tokio::pin!(interval_wait);

        while failure.is_none() {
            if !closing && stopped.borrow_and_update().is_some() {
                closing = true;
                receiver.close();
            }

            if !intervals_stopped && stop.flag.is_stopping() {
                interval_wait.set(wait_interval(&[]));
                intervals_stopped = true;
            }

            let input = tokio::select! {
                changed = stopped.changed(), if !closing => {
                    if let Err(error) = changed {
                        closing = true;
                        let error = error.er(|| WorkerError::new(WorkerCause::Transport));
                        failure = Some(WireFailure::from_tree(error));
                        break;
                    }
                    closing = true;
                    receiver.close();
                    continue;
                },
                _ = stop.flag.stopped(), if !intervals_stopped => continue,
                input = receiver.recv() => input,
                index = &mut interval_wait, if !intervals_stopped => {
                    let operation = AktorOperation::INTERVAL;
                    hooks.before(state, operation);
                    let interval = intervals[index].run.run(state);
                    if turn(&stop.flag, stopped, interval).await.is_some() {
                        hooks.after(state, operation);
                    } else if deadline_passed(stopped) {
                        break;
                    } else if let Err(post) = respond(replies, Outgoing::IntervalCut) {
                        failure = Some(response_failure(post.er_add(er_new!(crate::AktorPhase::Interval, crate::report::DEPENDENCY_STOPPED))));
                        break;
                    }
                    next[index] = crate::group::shutdown_deadline(crate::group::Instant::now(), intervals[index].every);
                    interval_wait.set(wait_interval(&next));
                    continue;
                },
            };

            let Some((id, operation, input)) = input else {
                break;
            };

            if let Err(error) = respond(replies, Outgoing::Started { id }) {
                let error = response_failure(error);
                failure = Some(error);
                break;
            }

            let registered = registry.resolve(&operation);
            let metadata = registered.map(|operation| AktorOperation {
                name: operation.name(),
                caller: core::panic::Location::caller(),
            });

            if let Some(operation) = metadata {
                hooks.before(state, operation);
            }

            let output = match registered {
                Some(operation) => {
                    match turn(
                        &stop.flag,
                        stopped,
                        registry::execute(operation, state, input),
                    )
                    .await
                    {
                        Some(Ok(output)) => Ok(output),
                        Some(Err(error)) => Err(WireFailure::from_tree(error)),
                        None if deadline_passed(stopped) => break,
                        None => {
                            if let Err(post) = respond(replies, Outgoing::TurnLost { id }) {
                                failure = Some(response_failure(post.er_add(er_new!(
                                    crate::AktorPhase::Call {
                                        name: operation.name().into(),
                                        caller: None
                                    },
                                    crate::report::DEPENDENCY_STOPPED
                                ))));
                                break;
                            }
                            continue;
                        }
                    }
                }
                None => Err(WireFailure::new(WorkerCause::UnknownOperation(
                    operation.into_owned(),
                ))),
            };

            if let Some(operation) = metadata {
                hooks.after(state, operation);
            }

            if let Err(error) = answer(replies, id, output, buffers) {
                failure = Some(error);
                break;
            }
        }

        if let Some(error) = failure.take() {
            receiver.close();
            let notified = if await_shutdown {
                failure = Some(error);
                true
            } else {
                match respond(replies, Outgoing::OperationFailed(error.clone())) {
                    Ok(()) => {
                        failure = Some(error);
                        true
                    }
                    Err(post) => {
                        failure = Some(response_failure(post.er_save("worker", error.report)));
                        false
                    }
                }
            };
            if notified
                && !closing
                && stopped.borrow_and_update().is_none()
                && let Err(error) = stopped.changed().await
            {
                let mut lost = error.er(|| WorkerError::<()>::new(WorkerCause::Transport));
                if let Some(previous) = failure.take() {
                    lost = lost.er_save("worker", previous.report);
                }
                failure = Some(WireFailure::from_tree(lost));
            }
        }

        stop.stop_worker();

        failure
    }

    fn retire(
        &self,
        failure: Option<WireFailure>,
        cleaned: Result<(), EndFailure>,
        cut: bool,
    ) -> Result<(), WireFailure> {
        let (result, sent_end) = match cleaned {
            Ok(()) => (Ok(()), false),
            Err(failure) => (Err(failure.error), failure.sent),
        };

        let retired = if sent_end {
            Outgoing::Retired
        } else {
            Outgoing::Finished(result.clone())
        };

        let reported_cut = cut && failure.is_none();
        let result = match (failure, result) {
            (None, result) => result,
            (Some(failure), Ok(())) => Err(failure),
            (Some(failure), Err(mut cleanup)) => {
                cleanup.report = crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup)
                    .er_save("worker", failure.report)
                    .er_save("cleanup", &cleanup.report)
                    .er_report();
                Err(cleanup)
            }
        };

        if let Err(post) = respond(&self.scope, retired) {
            let error = WorkerError::new(post.top.cause.clone());
            let failure = match result {
                Ok(()) => er_new!(error, post),
                Err(failure) => er_new!(error, post).er_save("worker", failure.report),
            };
            return Err(WireFailure::from_tree(failure));
        }

        close_after_bootstrap(self.scope.clone());
        if reported_cut {
            // The page received the cutoff. Throwing from bootstrap would report it as a crash too.
            Ok(())
        } else {
            result
        }
    }
}

pub fn start_error<E: Pak>(mut error: WireFailure, data: &E) -> WireFailure {
    match pakke::encode_value(data) {
        Ok(bytes) => error.error.data = Some(bytes),
        Err(codec) => {
            error.error.cause = WorkerCause::Codec;
            error.report = WorkerError::<()>::new(WorkerCause::Codec)
                .er_save("worker failure before encoding", error.report)
                .er_add(crate::worker::wire::codec_tree(codec))
                .er_report();
        }
    }

    error
}

fn wait_interval(next: &[crate::group::Instant]) -> impl Future<Output = usize> + use<> {
    let due = next
        .iter()
        .copied()
        .enumerate()
        .min_by_key(|(_, deadline)| *deadline);

    async move {
        match due {
            Some((index, deadline)) => {
                crate::group::shutdown::sleep_until(deadline).await;
                index
            }
            None => core::future::pending().await,
        }
    }
}
