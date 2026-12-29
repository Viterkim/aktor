use super::*;
use crate::{AktorPhase, report::DEPENDENCY_STOPPED};
use wasm_bindgen::JsCast;
use web_sys::{ErrorEvent, WorkerOptions, WorkerType};

impl Inner {
    fn new(capacity: usize, owner: (&str, AktorKillSwitch)) -> Rc<Self> {
        let (ready, _) = watch::channel(None);
        let (retirement, _) = watch::channel(None);

        Rc::new(Self {
            transport: RefCell::new(None),
            outstanding: RefCell::default(),
            queue: RefCell::default(),
            active: Cell::new(None),
            executing: Cell::new(false),
            sends_started: Cell::new(false),

            pump_held: Cell::new(false),
            shutdown_sent: Cell::new(false),
            next: Cell::new(0),
            closed: Cell::new(false),
            failed: Cell::new(false),

            accepted: Cell::new(false),
            first_failure: RefCell::new(None),
            init_entered: Cell::new(false),
            panic_posted: Cell::new(false),
            past_grace: Cell::new(false),
            capacity,
            name: owner.0.into(),
            runner: owner.1.is_runner(),
            group: owner.1,
            sessions: Sessions::default(),
            ready,
            finished: OnceCell::new(),
            retirement,
            end: RefCell::new(End::Waiting(None)),
            retained: RefCell::new(None),
        })
    }

    fn answer(
        self: &Rc<Self>,
        message: &str,
        id: u64,
        output: Result<Payload<'static>, WireFailure>,
    ) {
        if self.active.get() != Some(id) {
            let wrong = self.wrong_call(message, id);
            if let Err(error) = output {
                self.fail(error);
            }
            self.fail_cause(wrong);
            return;
        }

        self.active.set(None);
        self.executing.set(false);

        let work = self.outstanding.borrow_mut().remove(id);
        let Some(work) = work else {
            self.fail_cause(WorkerCause::lost_call(id));
            return;
        };
        self.queue.borrow_mut().watch.finished();

        self.pump_held.set(true);
        let record = |error| self.record_call_error(work.operation, error);
        let failure = match work.job {
            Job::Latest(Some(service)) => service.answer(output, &record),
            Job::Call {
                answer: Some(answer),
                ..
            } => answer(output, &record),
            Job::Latest(None) | Job::Call { answer: None, .. } => output.err().map(record),
        };

        if let Some(error) = failure {
            self.remember_failure(error);
        }

        self.pump_held.set(false);
        self.pump();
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
        owner: (&str, AktorKillSwitch),
    ) -> ErResult<Self, OpenErr> {
        let config = Payload::from(encode(config).er(OpenErr::config)?);

        let registry = registry::AktorRegistry::for_actor::<S, Role>().er(OpenErr::registry)?;
        let expected = registry.worker_build::<S>();

        let js_options = WorkerOptions::new();
        js_options.set_type(WorkerType::Module);

        let worker = open_worker(url, &js_options).er(OpenErr::create)?;
        let port = Rc::new(Port::new(&worker));

        let inner = Inner::new(capacity, owner);
        let mut initialize = Some((expected, config));

        let opened = Rc::new(Cell::new(None));
        let ready_value = opened.clone();
        let weak = Rc::downgrade(&inner);
        let message_port = port.clone();
        let message = Closure::own_assert_unwind_safe(move |event: MessageEvent| {
            let Some(inner) = weak.upgrade() else {
                return;
            };

            let (output, bytes) =
                match read_frame(&message_port, &event, Outgoing::payload, worker_version) {
                    Ok(frame) => frame,
                    Err(error) => {
                        inner.fail(WireFailure::from_tree(error));
                        return;
                    }
                };

            match output {
                Outgoing::Configure { version, build } => {
                    if inner.closed.get() {
                        return;
                    }

                    let Some((expected, config)) = initialize.take() else {
                        inner.fail_cause(inner.unexpected("Configure"));
                        return;
                    };

                    if version != VERSION {
                        inner.fail_cause(WorkerCause::version(VERSION, version));
                    } else if let Err(cause) = build.supports(&expected) {
                        inner.fail_cause(cause);
                    } else if let Err(error) = inner.post(&Incoming::Initialize { config }) {
                        inner.fail(WireFailure::from_tree(error));
                    } else {
                        inner.accepted.set(true);
                    }
                }
                Outgoing::Ready { says_started, .. } => {
                    if inner.failed.get() {
                        return inner.continue_shutdown();
                    }
                    if inner.ready.borrow().is_some() || !inner.accepted.get() {
                        return inner.fail_cause(inner.unexpected("Ready"));
                    }

                    inner.init_entered.set(true);
                    inner.group.init_evidence(InitState::Entered);
                    let value = match codec(|| decode(&bytes)) {
                        Ok(value) => value,
                        Err(error) => return inner.fail(WireFailure::from_tree(error)),
                    };

                    inner.group.init_evidence(InitState::Ready);
                    ready_value.set(Some(value));
                    inner.sends_started.set(says_started);
                    inner.ready.send_replace(Some(Ok(())));
                    inner.pump();
                }

                Outgoing::SetupRetired => inner.setup_retired(),

                Outgoing::InitNotRun {
                    version: VERSION,
                    error,
                } => inner.setup_failed("InitNotRun", ReadyFailure::not_run(error)),
                Outgoing::InitNotRun { version, error } => inner.fail(WireFailure::from_tree(
                    WorkerCause::version(VERSION, version)
                        .er_save("what the worker reported", error.report),
                )),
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
                Outgoing::OperationFailed(error) => inner.fail(error),
                Outgoing::ReadyFailed(failure) => {
                    inner.group.init_evidence(InitState::Entered);
                    inner.init_entered.set(true);
                    inner.fail(failure);
                }

                Outgoing::Started { id } => {
                    if inner.active.get() == Some(id) {
                        inner.executing.set(true);
                    } else if !inner.failed.get() {
                        inner.fail_cause(inner.wrong_call("Started", id));
                    }
                }

                Outgoing::Withdrawn { id } => inner.withdrawn(id),

                Outgoing::IntervalCut => {
                    inner.record_at(AktorPhase::Interval, &cut_turn());
                }

                Outgoing::Answer { id, output } => {
                    if !inner.failed.get() {
                        inner.answer("Answer", id, output.map(|_| bytes));
                    } else if let Err(error) = output {
                        inner.fail(error);
                    }
                }
                Outgoing::TurnLost { id } => {
                    if inner.failed.get() {
                        return;
                    }
                    if inner.closed.get() {
                        inner.answer("TurnLost", id, Err(cut_turn()));
                    } else {
                        inner.fail_cause(inner.unexpected("TurnLost"));
                    }
                }

                Outgoing::EndWaiting(wait) if inner.shutdown_sent.get() => {
                    inner.end.replace(End::Waiting(wait));
                }
                Outgoing::EndWaiting(_) => inner.fail_cause(inner.unexpected("EndWaiting")),
                Outgoing::EndReturned(error) => drop(inner.end_returned(Err(error))),
                Outgoing::Retired => {
                    let result = match &*inner.end.borrow() {
                        End::Returned(result) => Some(result.clone()),
                        End::Waiting(_) => None,
                    };
                    if let Some(result) = result {
                        inner.finish(result);
                    } else {
                        inner.fail_cause(inner.unexpected("Retired"));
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

            if let Some((_, message)) = error.message.split_once(WASM_IS_DEAD) {
                inner.script_failed(ScriptExit::Aborted, Polled::Nothing, |cause| {
                    cause.er_save("worker trap", message)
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
    WireFailure::from_tree(er_new!(WorkerCause::Closed, DEPENDENCY_STOPPED))
}
