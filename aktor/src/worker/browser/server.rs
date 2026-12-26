use super::*;
use crate::{
    local::hooks::{CallHooks, LocalTurns},
    operation::AktorOperation,
    panic::{Caught, panic_report},
    report::Panicked,
    setup::{AktorIntervalLogic, closures::AktorEndCall},
    stopping::{LocalStop, StopFlag, WORKER},
    turn::{Turn, end_timeout},
};
use core::{future::poll_fn, task::Poll, time::Duration};
use inbox::{Call, Inbox};
use setup::report_crash;
use wasm_bindgen::{JsCast, JsValue, prelude::wasm_bindgen};
use web_sys::DedicatedWorkerGlobalScope;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = reportError)]
    fn report_error(error: &js_sys::Error);
}

#[wasm_bindgen(inline_js = r#"
// Somebody can load this in Node to look at it, and there's no `self` there.
let close;

export function closeWorker() {
    (close ?? self.close).call(self);
}

export function onClose(tell) {
    close ??= self.close;
    self.close = () => {
        self.close = () => {};
        tell();
    };
}
"#)]
extern "C" {
    #[wasm_bindgen(js_name = closeWorker)]
    fn close_worker();
    #[wasm_bindgen(js_name = onClose)]
    fn on_close(tell: &JsValue);
}

/// The page never hears of a closed worker, so its calls would wait forever and `end` couldn't run.
/// Now `self.close()` closes the app instead, and we go when `end` is through.
pub(super) fn keep_open() {
    let tell = Closure::<dyn Fn()>::new(|| {
        let failure = er_new!(WorkerCause::Crashed, "somebody called `self.close()` in it");
        let failure = Outgoing::OperationFailed(WireFailure::from_tree(failure));
        if let Err(error) = report_to_page(failure) {
            log_error(&error.er_report());
        }
    });
    on_close(&tell.into_js_value());
}

thread_local! {
    pub(super) static POLLED: Cell<Polled> = const { Cell::new(Polled::Nothing) };
    pub(super) static PANICS: RefCell<Vec<Heard>> = const { RefCell::new(Vec::new()) };
}

pub(super) struct Heard {
    pub panic: Panicked,
    /// It wasn't in a poll, so the hook sent it to the page itself.
    pub told: bool,
}

/// An `on_stop` that panics doesn't stop the poll it's in. The page has to hear it before we say that we're done.
pub(super) fn tell_caught(stop: &LocalStop) {
    for payload in stop.take_caught() {
        let mut panics = panic_report(payload);
        PANICS.with_borrow(|heard| {
            panics.retain(|panic| {
                !heard
                    .iter()
                    .any(|heard| heard.told && heard.panic == *panic)
            });
        });
        if !panics.is_empty() {
            report_crash(
                Crash::Panicked(panics),
                ScriptExit::Running,
                Polled::Nothing,
            );
        }
    }
}

struct Handler {
    inbox: Rc<Inbox>,
    stop: Arc<LocalStop>,
    port: Rc<Port>,
    scope: DedicatedWorkerGlobalScope,
    _callback: Closure<dyn FnMut(MessageEvent)>,
}
impl Drop for Handler {
    fn drop(&mut self) {
        self.scope.set_onmessage(None);
    }
}

#[track_caller]
pub(super) fn respond(
    scope: &DedicatedWorkerGlobalScope,
    output: Outgoing,
) -> ErResult<(), WorkerCause> {
    send(&Port::new(scope), &output)
}

#[track_caller]
fn send(port: &Port, output: &Outgoing) -> ErResult<(), WorkerCause> {
    port.outgoing(output).er_with(|err| err.cause())
}

fn answer(
    port: &Port,
    id: u64,
    output: Result<Payload<'static>, WireFailure>,
) -> Result<(), WireFailure> {
    let message = Outgoing::Answer { id, output };
    if let Err(post) = send(port, &message) {
        let post = match message {
            Outgoing::Answer {
                output: Err(failure),
                ..
            } => post.er_save("what it wanted to report", failure.report),
            _ => post,
        };
        return Err(WireFailure::from_tree(post));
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
        .er_val(|exception| exception)
}

#[derive(Er)]
pub(super) struct SendNoticeErr {
    notice: &'static str,
}
pub(super) fn send_start_failure(
    scope: &DedicatedWorkerGlobalScope,
    failure: Outgoing,
    release: impl FnOnce(),
) -> ErResult<(), SendNoticeErr> {
    respond(scope, failure).er("startup failure")?;
    release();
    setup_retired(scope).er("retirement")
}

pub fn setup_retired(scope: &DedicatedWorkerGlobalScope) -> ErResult<(), WorkerCause> {
    if let Ok(stop) = WORKER.try_get() {
        stop.stop_worker();
        tell_caught(&stop);
    }

    respond(scope, Outgoing::SetupRetired)?;
    close_after_bootstrap();
    Ok(())
}

fn close_after_bootstrap() {
    // Let the bootstrap receive the serve result before closing the worker's event loop.
    wasm_bindgen_futures::spawn_local(async move {
        crate::slot::yield_now().await;
        close_worker();
    });
}

pub(super) fn log_error(report: &str) {
    report_error(&js_sys::Error::new(report));
}

#[derive(Er)]
pub(super) enum ReportErr {
    Scope,
    Send,
}
pub(super) fn report_to_page(message: Outgoing) -> ErResult<(), ReportErr> {
    let scope = scope().er(ReportErr::scope)?;
    let exit = match &message {
        Outgoing::Crashed { exit, .. } => *exit,
        _ => ScriptExit::Running,
    };
    let result = respond(&scope, message).er(ReportErr::send);

    match exit {
        ScriptExit::Running => {}
        // The trap leaves the executor's task borrowed.
        ScriptExit::Aborted => close_worker(),
    }
    result
}

pub struct WorkerInterval<S> {
    pub every: Duration,
    pub run: Box<dyn AktorIntervalLogic<S>>,
}

pub struct ServerSetup {
    pub(super) scope: DedicatedWorkerGlobalScope,
    pub(super) registry: registry::AktorRegistry,
}
shows! { [] ServerSetup; }

enum Work {
    Call(Call),
    Interval(usize),
    Turn,
    Done,
}

struct Failure {
    error: WireFailure,
    sent: bool,
}
impl Failure {
    fn post(scope: &DedicatedWorkerGlobalScope, error: WireFailure) -> Self {
        match respond(scope, Outgoing::OperationFailed(error.clone())) {
            Ok(()) => Self { error, sent: true },
            Err(post) => Self {
                error: WireFailure::from_tree(
                    post.er_save("what it wanted to report", error.report),
                ),
                sent: false,
            },
        }
    }

    fn post_end(mut error: WireFailure) -> Self {
        let sent = match report_to_page(Outgoing::EndReturned(error.clone())) {
            Ok(()) => true,
            Err(post) => {
                error.report = crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup)
                    .er_save("what it wanted to report", &error.report)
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
    inbox: &Inbox,
    polled: Polled,
    call: F,
) -> Option<F::Output> {
    let mut call = core::pin::pin!(call);
    let mut cut = core::pin::pin!(inbox.cut());
    let mut lost = Turn::default();

    poll_fn(|cx| {
        if cut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }

        POLLED.set(polled);
        let output = crate::turn::poll_turn(cx, call.as_mut(), &mut lost, || drain.is_stopping());
        if output.is_pending() {
            POLLED.set(Polled::Actor);
        }

        output
    })
    .await
}

pub(super) async fn serve_logic<S: 'static, End, Mode>(
    mut state: S,
    payload: Result<Payload<'static>, WireFailure>,
    cleanup: End,
    setup: ServerSetup,
    mut hooks: CallHooks<S>,
    mut intervals: Vec<WorkerInterval<S>>,
) -> Result<(), WireFailure>
where
    End: AktorEndCall<S, Mode>,
{
    let ServerSetup { scope, registry } = setup;
    let mut handler = Handler::listen(scope);
    let served =
        Caught::new(handler.serve(&mut state, &mut hooks, &mut intervals, &registry, payload))
            .await;
    let failure = match served {
        Ok(failure) => failure,
        Err(payload) => Some(handler.crashed(panic_report(payload)).await),
    };

    // `end` can wait for something an interval still holds.
    if let Err(payload) = crate::panic::catch(|| drop(intervals)) {
        report_crash(
            Crash::Panicked(panic_report(payload)),
            ScriptExit::Running,
            Polled::Nothing,
        );
    }

    let cleanup_expired = |message: String| Failure {
        error: WireFailure::from_tree(er_new!(WorkerCause::Cleanup, message)),
        sent: false,
    };
    let (cleaned, cut) = if handler.inbox.deadline_passed() {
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
            POLLED.set(Polled::End);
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
            () = handler.inbox.cut() => {
                let message = turn.waiting().map(end_timeout)
                    .unwrap_or_else(|| "Worker cleanup exceeded its deadline".into());
                (Err(cleanup_expired(message)), true)
            },
            output = Caught::new(run) => match output {
                Ok(Ok(())) => (Ok(()), false),
                Ok(Err((data, report))) => {
                    let failure = Failure::post_end(WireFailure::cleanup(report));
                    drop(data);
                    (Err(failure), false)
                }
                Err(payload) => {
                    let error = er_new!(WorkerCause::Cleanup, panic_report(payload));
                    (Err(Failure::post_end(WireFailure::from_tree(error))), false)
                }
            },
        }
    };

    drop(hooks);
    handler.retire(failure, cleaned, cut)
}

impl Handler {
    fn listen(scope: DedicatedWorkerGlobalScope) -> Self {
        let inbox = Rc::<Inbox>::default();
        let stop = WORKER.get();
        let port = Rc::new(Port::new(&scope));

        let (received, draining, replies) = (inbox.clone(), stop.clone(), port.clone());
        let callback = Closure::own_assert_unwind_safe(move |event: MessageEvent| {
            let (input, bytes) = match read_frame(&replies, &event, Incoming::payload, |_| None) {
                Ok(frame) => frame,
                Err(error) => fatal(WireFailure::from_tree(error)),
            };

            match input {
                Incoming::Closing => {
                    draining.stop_worker();
                    received.wake();
                }
                Incoming::Shutdown { deadline_ns } => {
                    received.stop_at(deadline_ns);
                    draining.stop_worker();
                }

                Incoming::Call { id, operation, .. } => {
                    if let Err(cause) = received.push((id, operation, bytes))
                        && let Err(failure) = answer(&replies, id, Err(WireFailure::new(cause)))
                    {
                        fatal(failure);
                    }
                }
                Incoming::GaveUp { id } => {
                    if received.withdraw(id)
                        && let Err(error) = send(&replies, &Outgoing::Withdrawn { id })
                    {
                        fatal(WireFailure::from_tree(error));
                    }
                }
                Incoming::Initialize { .. } => fatal(WireFailure::new(input.unexpected("Call"))),
            }
        });

        scope.set_onmessage(Some(callback.as_ref().unchecked_ref()));

        Self {
            inbox,
            stop,
            port,
            scope,
            _callback: callback,
        }
    }

    async fn serve<S: 'static>(
        &mut self,
        state: &mut S,
        hooks: &mut CallHooks<S>,
        intervals: &mut [WorkerInterval<S>],
        registry: &registry::AktorRegistry,
        payload: Result<Payload<'static>, WireFailure>,
    ) -> Option<Failure> {
        let Handler {
            inbox,
            stop,
            port,
            scope: replies,
            ..
        } = self;
        let says_started = !intervals.is_empty() || hooks.turn.is_some();
        let mut turns = LocalTurns::new(hooks.turn.is_some());

        let (announcement, mut failure) = match payload {
            Ok(payload) => (
                Outgoing::Ready {
                    says_started,
                    payload,
                },
                None,
            ),
            Err(error) => (Outgoing::ReadyFailed(error.clone()), Some(error)),
        };
        let await_shutdown = match respond(replies, announcement) {
            Ok(()) => failure.is_some(),
            Err(post) => {
                let post = match failure {
                    Some(error) => post.er_save("what it wanted to report", error.report),
                    None => post,
                };
                failure = Some(WireFailure::from_tree(post));
                false
            }
        };

        let mut next: Vec<_> = intervals
            .iter()
            .map(|interval| {
                crate::group::shutdown_deadline(crate::group::Instant::now(), interval.every)
            })
            .collect();

        let interval_wait = wait_interval(&next);
        tokio::pin!(interval_wait);
        let mut calls_first = false;

        while failure.is_none() {
            if core::mem::take(&mut turns.due)
                && let Some(turn) = &hooks.turn
            {
                POLLED.set(Polled::Turn);
                turns.next = turn.run(state);
            }
            POLLED.set(Polled::Actor);

            let work = poll_fn(|cx| {
                inbox.listen(cx);

                if calls_first && let Some(call) = inbox.pop() {
                    return Poll::Ready(Work::Call(call));
                }
                if !stop.flag.is_stopping()
                    && let Poll::Ready(index) = interval_wait.as_mut().poll(cx)
                {
                    return Poll::Ready(Work::Interval(index));
                }
                if let Some(call) = inbox.pop() {
                    return Poll::Ready(Work::Call(call));
                }

                if inbox.is_stopping() {
                    Poll::Ready(Work::Done)
                } else {
                    hooks.poll_turn(&mut turns, cx).map(|()| Work::Turn)
                }
            })
            .await;
            turns.due = hooks.turn.is_some();

            let (id, operation, input) = match work {
                Work::Call(call) => call,
                Work::Done => break,
                Work::Turn => {
                    // The page's calls are messages, they only come in between two tasks.
                    crate::slot::yield_now().await;
                    continue;
                }
                Work::Interval(index) => {
                    let operation = AktorOperation::INTERVAL;
                    hooks.before(state, operation);

                    let interval = intervals[index].run.run(state);
                    if turn(&stop.flag, inbox, Polled::Actor, interval)
                        .await
                        .is_some()
                    {
                        hooks.after(state, operation);
                    } else if inbox.deadline_passed() {
                        break;
                    } else if let Err(post) = respond(replies, Outgoing::IntervalCut) {
                        failure = Some(WireFailure::from_tree(post.er_add(er_new!(
                            crate::AktorPhase::Interval,
                            crate::report::DEPENDENCY_STOPPED
                        ))));
                        break;
                    }

                    next[index] = crate::group::shutdown_deadline(
                        crate::group::Instant::now(),
                        intervals[index].every,
                    );
                    interval_wait.set(wait_interval(&next));
                    calls_first = true;
                    continue;
                }
            };
            calls_first = false;

            if says_started && let Err(error) = send(port, &Outgoing::Started { id }) {
                let error = WireFailure::from_tree(error);
                failure = Some(error);
                break;
            }

            let registered = registry.resolve(&operation);
            let metadata = registered.map(|operation| AktorOperation {
                name: operation.name(),
                caller: core::panic::Location::caller(),
            });

            POLLED.set(Polled::Call(id));
            if let Some(operation) = metadata {
                hooks.before(state, operation);
            }

            let output = match registered {
                Some(operation) => {
                    let call = registry::execute(operation, state, input);

                    match turn(&stop.flag, inbox, Polled::Call(id), call).await {
                        Some(Ok(output)) => Ok(Payload::from(output)),
                        Some(Err(error)) => Err(WireFailure::from_tree(error)),
                        None if inbox.deadline_passed() => break,
                        None => {
                            if let Err(post) = send(port, &Outgoing::TurnLost { id }) {
                                failure = Some(WireFailure::from_tree(post.er_add(er_new!(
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

            if let Err(error) = answer(port, id, output) {
                failure = Some(error);
                break;
            }
        }

        POLLED.set(Polled::Actor);

        let failure = match failure {
            None => None,
            Some(error) => {
                inbox.close();

                let failure = if await_shutdown {
                    Failure { error, sent: true }
                } else {
                    Failure::post(replies, error)
                };
                if failure.sent {
                    inbox.stopping().await;
                }

                Some(failure)
            }
        };

        stop.stop_worker();

        failure
    }

    /// The page closes us over this like over any other failure, and then `end` runs.
    async fn crashed(&self, panics: Vec<Panicked>) -> Failure {
        self.inbox.close();
        let crash = Outgoing::Crashed {
            crash: Crash::Panicked(panics.clone()),
            exit: ScriptExit::Running,
            polled: POLLED.replace(Polled::Actor),
        };

        let (error, sent) = match report_to_page(crash) {
            Ok(()) => (er_new!(WorkerCause::Crashed), true),
            Err(post) => (er_new!(WorkerCause::Crashed, post), false),
        };
        if sent {
            self.inbox.stopping().await;
        }

        self.stop.stop_worker();
        Failure {
            error: WireFailure::from_tree(error.er_add(panics)),
            sent,
        }
    }

    fn retire(
        &self,
        failure: Option<Failure>,
        cleaned: Result<(), Failure>,
        cut: bool,
    ) -> Result<(), WireFailure> {
        tell_caught(&self.stop);
        let (cleaned, sent_end) = match cleaned {
            Ok(()) => (Ok(()), false),
            Err(failure) => (Err(failure.error), failure.sent),
        };
        let (failure, unheard) = match failure {
            Some(failure) if failure.sent => (Some(failure.error), None),
            Some(failure) => (Some(failure.error.clone()), Some(failure.error)),
            None => (None, None),
        };

        let reported_cut = cut && failure.is_none();
        let result = match (failure, cleaned.clone()) {
            (None, result) => result,
            (Some(failure), Ok(())) => Err(failure),
            (Some(failure), Err(mut cleanup)) => {
                cleanup.report = crate::AktorPhase::Worker(crate::AktorWorkerPhase::Cleanup)
                    .er_save("what broke before its `end`", failure.report)
                    .er_save("what your `end` returned", &cleanup.report)
                    .er_report();
                Err(cleanup)
            }
        };

        let finished = |result| Outgoing::Finished {
            result,
            past_grace: cut,
        };
        let retired = match (unheard, sent_end) {
            (None, true) => Outgoing::Retired,
            (None, false) => finished(cleaned),
            (Some(failure), true) => finished(Err(failure)),
            (Some(_), false) => finished(result.clone()),
        };

        if let Err(post) = respond(&self.scope, retired) {
            let post = match result {
                Ok(()) => post,
                Err(failure) => post.er_save("what it wanted to report", failure.report),
            };
            return Err(WireFailure::from_tree(post));
        }

        close_after_bootstrap();
        if reported_cut {
            // The page received the cutoff. Throwing from bootstrap would report it as a crash too.
            Ok(())
        } else {
            result
        }
    }
}

pub fn start_error<E: Pak>(mut error: WireFailure, data: &E) -> WireFailure {
    match encode(data) {
        Ok(sent) => error.data = Some(Payload::from(sent)),
        Err(codec) => {
            error.cause = WorkerCause::Codec;
            error.report = er_new!(WorkerCause::Codec, codec)
                .er_save("what it wanted to report", error.report)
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
