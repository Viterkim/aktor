use super::*;
use wasm_bindgen::JsCast;
use web_sys::{ErrorEvent, WorkerOptions, WorkerType};

impl Inner {
    fn new(
        capacity: usize,
        stuck: crate::AktorStuck,
        owner: (&str, crate::AktorKillSwitch),
    ) -> Rc<Self> {
        let (ready, _) = watch::channel(None);
        let (finished, _) = watch::channel(None);
        let (retirement, _) = watch::channel(None);
        Rc::new(Self {
            transport: RefCell::new(None),
            outstanding: RefCell::default(),
            queue: RefCell::default(),
            active: Cell::new(None),
            executing: Cell::new(false),
            says_started: Cell::new(false),

            pump_held: Cell::new(false),
            shutdown_sent: Cell::new(false),
            next: Cell::new(0),
            closed: Cell::new(false),
            failed: Cell::new(false),

            accepted: Cell::new(false),
            stuck,
            uncertain: RefCell::new(Vec::new()),
            failure: RefCell::new(None),
            init_entered: Cell::new(false),
            panic_posted: Cell::new(false),
            past_grace: Cell::new(false),
            capacity,
            name: owner.0.into(),
            runner: owner.1.is_runner(),
            group: owner.1,
            sessions: Sessions::default(),
            ready,
            finished,
            retirement,
            end: watch::channel(End::Waiting(None)).0,
            retained: RefCell::new(None),
        })
    }
}

#[derive(Er)]
pub(crate) enum OpenErr {
    Config,
    Registry,
    Create,
}
impl OpenErr {
    pub fn public(&self) -> WorkerCause {
        match self {
            Self::Config => WorkerCause::Codec,
            Self::Registry | Self::Create => WorkerCause::Setup,
        }
    }
}
impl<S: AktorWebWorkerContract> AktorWebWorker<S> {
    pub(crate) fn configured<Role: 'static>(
        url: &str,
        capacity: usize,
        config: &S::Config,
        stuck: crate::AktorStuck,
        owner: (&str, crate::AktorKillSwitch),
    ) -> ErResult<Self, OpenErr> {
        let config = Payload::from(encode(config).er(OpenErr::config)?);

        let registry = registry::AktorRegistry::for_actor::<S, Role>().er(OpenErr::registry)?;
        let expected = registry.worker_build::<S>();

        let js_options = WorkerOptions::new();
        js_options.set_type(WorkerType::Module);

        let worker = open_worker(url, &js_options).er(OpenErr::create)?;
        let port = Rc::new(Port::new(&worker));

        let inner = Inner::new(capacity, stuck, owner);
        let mut initialize = Some((expected, config));

        let opened = Rc::new(Cell::new(None));
        let stored = opened.clone();
        let weak = Rc::downgrade(&inner);
        let received = port.clone();
        let message = Closure::own_assert_unwind_safe(move |event: MessageEvent| {
            let Some(inner) = weak.upgrade() else {
                return;
            };

            let (output, bytes) =
                match read_frame(&received, &event, Outgoing::payload, worker_version) {
                    Ok(frame) => frame,
                    Err(error) => {
                        inner.fail_error(WireFailure::from_tree(error));
                        return;
                    }
                };

            match output {
                Outgoing::Configure { version, build } => {
                    if inner.closed.get() {
                        return;
                    }

                    let Some((expected, config)) = initialize.take() else {
                        inner.fail(inner.unexpected("Configure"));
                        return;
                    };

                    if version != VERSION {
                        inner.fail(WorkerCause::version(VERSION, version));
                    } else if let Err(cause) = build.supports(&expected) {
                        inner.fail(cause);
                    } else if let Err(error) = inner.post(&Incoming::Initialize { config }) {
                        inner.fail_error(WireFailure::from_tree(error));
                    } else {
                        inner.accepted.set(true);
                    }
                }
                Outgoing::Ready { says_started, .. } => {
                    if inner.failed.get() {
                        inner.continue_shutdown(false);
                    } else if inner.ready.borrow().is_some() || !inner.accepted.get() {
                        inner.fail(inner.unexpected("Ready"));
                    } else {
                        inner.init_entered.set(true);
                        inner.group.init_evidence(crate::InitState::Entered);

                        match codec(|| decode(&bytes)) {
                            Ok(value) => {
                                inner.group.init_evidence(crate::InitState::Ready);
                                stored.set(Some(value));
                                inner.says_started.set(says_started);
                                inner.ready.send_replace(Some(Ok(())));
                                inner.pump();
                            }
                            Err(error) => inner.fail_error(WireFailure::from_tree(error)),
                        }
                    }
                }

                Outgoing::SetupRetired => inner.setup_retired(),

                Outgoing::InitNotRun {
                    version: VERSION,
                    error,
                } => inner.setup_failed("InitNotRun", ReadyFailure::not_run(error)),
                Outgoing::InitNotRun { version, error } => {
                    inner.fail_error(WireFailure::from_tree(
                        WorkerCause::version(VERSION, version)
                            .er_save("what the worker reported", error.report),
                    ))
                }
                Outgoing::SetupFailed { mut error, data } => {
                    error.data = data.map(|_| bytes);
                    inner.setup_failed("SetupFailed", ReadyFailure::entered(error));
                }
                Outgoing::Crashed {
                    crash,
                    exit,
                    polled,
                } => {
                    inner.panic_posted.set(true);
                    inner.script_failed(exit, polled, |error| crash.below(error));
                }
                Outgoing::OperationFailed(error) => inner.fail_error(error),
                Outgoing::ReadyFailed(failure) => {
                    inner.group.init_evidence(crate::InitState::Entered);
                    inner.init_entered.set(true);
                    inner.fail_error(failure);
                }

                Outgoing::Started { id } => {
                    if inner.active.get() == Some(id) {
                        inner.executing.set(true);
                    } else if !inner.failed.get() {
                        inner.fail(inner.wrong_call("Started", id));
                    }
                }

                Outgoing::Withdrawn { id } => inner.withdrawn(id),

                Outgoing::IntervalCut => {
                    inner.record_at(crate::AktorPhase::Interval, &cut_turn());
                }

                frame @ (Outgoing::Answer { .. } | Outgoing::TurnLost { .. }) => {
                    if inner.failed.get() {
                        if let Outgoing::Answer {
                            output: Err(error), ..
                        } = frame
                        {
                            inner.fail_error(error);
                        }
                        return;
                    }
                    let (message, id, output) = match frame {
                        Outgoing::Answer { id, output } => ("Answer", id, output.map(|_| bytes)),
                        Outgoing::TurnLost { id } if inner.closed.get() => {
                            ("TurnLost", id, Err(cut_turn()))
                        }
                        _ => {
                            inner.fail(inner.unexpected("TurnLost"));
                            return;
                        }
                    };
                    if inner.active.get() != Some(id) {
                        let wrong = inner.wrong_call(message, id);
                        if let Err(error) = output {
                            inner.fail_error(error);
                        }
                        inner.fail(wrong);
                        return;
                    }

                    inner.active.set(None);
                    inner.executing.set(false);

                    let work = inner.outstanding.borrow_mut().remove(id);
                    let Some(work) = work else {
                        inner.fail(WorkerCause::lost_call(id));
                        return;
                    };
                    inner.queue.borrow_mut().watch.finished();

                    inner.pump_held.set(true);
                    let record = |mut error: WireFailure| {
                        let notice = inner.record_at(work.operation.phase(), &error);
                        error.failure_id = Some(notice);
                        error
                    };
                    let failure = match work.job {
                        Job::Latest(Some(service)) => service.answer(output, &record),
                        Job::Call {
                            answer: Some(answer),
                            ..
                        } => answer(output, &record),
                        Job::Latest(None) | Job::Call { answer: None, .. } => {
                            output.err().map(record)
                        }
                    };

                    if let Some(error) = failure {
                        inner.remember_failure(error);
                    }

                    inner.pump_held.set(false);
                    inner.pump();
                }

                Outgoing::EndWaiting(wait) if inner.shutdown_sent.get() => {
                    inner.end.send_replace(End::Waiting(wait));
                }
                Outgoing::EndWaiting(_) => inner.fail(inner.unexpected("EndWaiting")),
                Outgoing::EndReturned(error) => drop(inner.end_returned(Err(error))),
                Outgoing::Retired => {
                    let result = match &*inner.end.borrow() {
                        End::Returned(result) => Some(result.clone()),
                        End::Waiting(_) => None,
                    };
                    if let Some(result) = result {
                        inner.finish(result);
                    } else {
                        inner.fail(inner.unexpected("Retired"));
                    }
                }
                Outgoing::Finished { result, past_grace } => {
                    inner.past_grace.set(past_grace);
                    inner.worker_finished(result);
                }
            }
        });

        let weak = Rc::downgrade(&inner);
        let url = url.to_owned();
        let error = Closure::own_assert_unwind_safe(move |event: Event| {
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let error = worker_error(&event, &url);

            if let Some((_, said)) = error.message.split_once(WASM_IS_DEAD) {
                inner.script_failed(ScriptExit::Aborted, Polled::Nothing, |cause| {
                    cause.er_save("worker trap", said)
                });
            } else if !inner.panic_posted.replace(false) {
                inner.script_failed(ScriptExit::Running, Polled::Nothing, |cause| {
                    cause.er_add(error)
                });
            }
        });

        worker.set_onmessage(Some(message.as_ref().unchecked_ref()));
        worker.set_onerror(Some(error.as_ref().unchecked_ref()));
        *inner.transport.borrow_mut() = Some(WorkerTransport {
            worker,
            port,
            _message: message,
            _error: error,
        });

        *inner.retained.borrow_mut() = Some(inner.clone());

        Ok(Self {
            role: PhantomData,
            opened,
            inner,
        })
    }
}

#[derive(Er)]
struct OpenWorkerErr {
    url: String,
    exception: JsData,
}
fn open_worker(url: &str, options: &WorkerOptions) -> ErResult<web_sys::Worker, OpenWorkerErr> {
    web_sys::Worker::new_with_options(url, options).er_val(|exception| (url, exception))
}

#[derive(Er)]
struct ScriptError {
    source: String,
    line: u32,
    column: u32,
    message: String,
}

fn worker_error(event: &Event, url: &str) -> ScriptError {
    let (message, filename, line, column) = event
        .dyn_ref::<ErrorEvent>()
        .map(|error| {
            (
                error.message(),
                error.filename(),
                error.lineno(),
                error.colno(),
            )
        })
        .unwrap_or_default();
    let source = if filename.is_empty() { url } else { &filename };
    let message = if message.is_empty() {
        "worker failed to load or execute"
    } else {
        &message
    };

    ScriptError::new(source, line, column, message)
}

fn cut_turn() -> WireFailure {
    WireFailure::from_tree(er_new!(
        WorkerCause::Closed,
        crate::report::DEPENDENCY_STOPPED
    ))
}
