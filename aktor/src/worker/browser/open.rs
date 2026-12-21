use super::*;
use wasm_bindgen::JsCast;
use web_sys::{ErrorEvent, WorkerOptions, WorkerType};

impl<W: AktorWorkerContract> AktorWorker<W> {
    fn new_inner(
        options: AktorWorkerOptions,
        stuck: crate::AktorStuck,
        owner: (&str, crate::AktorKillSwitch),
    ) -> Rc<Inner> {
        let (ready, _) = watch::channel(None);
        let (finished, _) = watch::channel(None);
        let (retirement, _) = watch::channel(None);
        Rc::new(Inner {
            transport: RefCell::new(None),
            outstanding: RefCell::new(HashMap::new()),
            queue: RefCell::new(VecDeque::new()),
            active: Cell::new(None),
            executing: Cell::new(false),

            pump_scheduled: Cell::new(false),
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
            count: Arc::new(Semaphore::new(options.max_outstanding_calls)),
            bytes: Arc::new(Semaphore::new(options.max_outstanding_bytes)),
            buffers: Buffers::new(options.max_outstanding_bytes),
            options,
            name: owner.0.into(),
            runner: owner.1.is_runner(),
            group: owner.1,
            sessions: RefCell::new(Vec::new()),
            prune_at: Cell::new(64),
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
    Options,
    Registry,
    Create,
}
impl OpenErr {
    pub fn public(&self) -> WorkerError {
        let cause = match self {
            Self::Config => WorkerCause::Codec,
            Self::Options | Self::Registry | Self::Create => WorkerCause::Setup,
        };
        WorkerError::new(cause)
    }
}
impl<W: AktorWorkerContract> AktorWorker<W> {
    pub(crate) fn configured(
        url: &str,
        options: AktorWorkerOptions,
        config: &W::Config,
        stuck: crate::AktorStuck,
        owner: (&str, crate::AktorKillSwitch),
    ) -> ErResult<Self, OpenErr> {
        let config = crate::worker::wire::codec(encode_value(config), OpenErr::config)?;
        options.validate().er(OpenErr::options)?;

        #[cfg(feature = "wasm_browser_worker_server")]
        warn_server_feature();

        let registry =
            registry::Registry::for_actor::<W::State, W::Role>().er(OpenErr::registry)?;
        let expected = registry.worker_build::<W>();

        let js_options = WorkerOptions::new();
        js_options.set_type(WorkerType::Module);

        let worker = open_worker(url, &js_options).er(OpenErr::create)?;

        let inner = Self::new_inner(options, stuck, owner);
        let mut initialize = Some((expected, config));

        let opened = Rc::new(Cell::new(None));
        let stored = opened.clone();
        let weak = Rc::downgrade(&inner);
        let message = Closure::new(move |event: MessageEvent| {
            let Some(inner) = weak.upgrade() else {
                return;
            };

            let (output, bytes, buffer) = match read_frame(event, Outgoing::payload) {
                Ok(frame) => frame,
                Err(error) => {
                    let cause = error.top.cause();
                    inner.fail_error(WireFailure::from_tree(
                        error.er(|| WorkerError::<()>::new(cause)),
                    ));
                    return;
                }
            };
            if matches!(output, Outgoing::Answer { .. }) && inner.finished.borrow().is_none() {
                inner.buffers.retain(buffer);
            }

            match output {
                Outgoing::Configure { version, build } => {
                    if inner.closed.get() {
                        return;
                    }

                    let Some((expected, config)) = initialize.take() else {
                        inner.fail(WorkerCause::Protocol);
                        return;
                    };

                    if version != VERSION {
                        inner.fail(WorkerCause::version(VERSION, version));
                    } else if let Err(cause) = build.supports(&expected) {
                        inner.fail_start(ReadyFailure::not_run(WireFailure::new(cause)));
                    } else if let Err(error) = inner.post(&Incoming::Initialize {
                        options: inner.options.clone(),
                        config,
                    }) {
                        let failure = impls::inner::PostErr::failure(error);
                        inner.fail_start(ReadyFailure::not_run(failure));
                    } else {
                        inner.accepted.set(true);
                    }
                }
                Outgoing::Ready { payload: _ } => {
                    if inner.failed.get() {
                        inner.continue_shutdown(false);
                    } else if inner.ready.borrow().is_some() || !inner.accepted.get() {
                        inner.fail(WorkerCause::Protocol);
                    } else {
                        inner.init_entered.set(true);
                        inner.group.init_evidence(crate::InitState::Entered);
                        match decode_value(&bytes) {
                            Ok(value) => {
                                inner.group.init_evidence(crate::InitState::Ready);
                                stored.set(Some(value));
                                inner.ready.send_replace(Some(Ok(())));
                                inner.pump();
                            }
                            Err(error) => inner.fail_error(WireFailure::from_tree(er_new!(
                                WorkerError::new(WorkerCause::Codec),
                                crate::worker::wire::codec_tree(error)
                            ))),
                        }
                    }
                }

                Outgoing::SetupRetired => inner.setup_retired(),

                Outgoing::InitNotRun {
                    version: VERSION,
                    error,
                } => inner.setup_failed(ReadyFailure::not_run(error)),
                Outgoing::InitNotRun { .. } => inner.fail(WorkerCause::Protocol),
                Outgoing::SetupFailed(error) => inner.setup_failed(ReadyFailure::entered(error)),
                Outgoing::Panic { report, exit } => {
                    inner.panic_posted.set(true);
                    inner.script_failed(exit, |error| error.er_save("worker panic", report));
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
                        inner.fail(WorkerCause::Protocol);
                    }
                }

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
                    let (id, output) = match frame {
                        Outgoing::Answer { id, output } => (id, output.map(|_| bytes)),
                        Outgoing::TurnLost { id } if inner.closed.get() => (id, Err(cut_turn())),
                        _ => {
                            inner.fail(WorkerCause::Protocol);
                            return;
                        }
                    };
                    if inner.active.get() != Some(id) {
                        if let Err(error) = output {
                            inner.fail_error(error);
                        }
                        inner.fail(WorkerCause::Protocol);
                        return;
                    }

                    inner.active.set(None);
                    inner.executing.set(false);

                    let work = inner.outstanding.borrow_mut().remove(&id);
                    let Some(work) = work else {
                        inner.fail(WorkerCause::Protocol);
                        return;
                    };
                    let record = |mut error: WireFailure| {
                        let notice = inner.record_at(work.operation.phase(), &error);
                        error.failure_id = Some(notice);
                        error
                    };
                    let failure = match (work.service, work.answer) {
                        (Some(service), None) => service.answer(output, &record),
                        (None, Some(answer)) => answer(output, &record),
                        (None, None) => output.err().map(record),
                        (Some(_), Some(_)) => {
                            inner.fail(WorkerCause::Protocol);
                            return;
                        }
                    };

                    if let Some(error) = failure {
                        inner.remember_failure(error);
                    }

                    inner.pump();
                }

                Outgoing::EndWaiting(wait) if inner.shutdown_sent.get() => {
                    inner.end.send_replace(End::Waiting(wait));
                }
                Outgoing::EndWaiting(_) => inner.fail(WorkerCause::Protocol),
                Outgoing::EndReturned(error) if inner.shutdown_sent.get() => {
                    drop(inner.end_returned(Err(error)));
                }
                Outgoing::Retired => {
                    let result = match &*inner.end.borrow() {
                        End::Returned(result) => Some(result.clone()),
                        End::Waiting(_) => None,
                    };
                    if let Some(result) = result {
                        inner.finish(result);
                    } else {
                        inner.fail(WorkerCause::Protocol);
                    }
                }
                Outgoing::EndReturned(error) => {
                    inner.record_release(Some(&error));
                    inner.fail(WorkerCause::Protocol);
                }
                Outgoing::Finished(result) => {
                    if !inner.shutdown_sent.get() || !inner.outstanding.borrow().is_empty() {
                        inner.record_release(result.as_ref().err());
                        inner.fail(WorkerCause::Protocol);
                    } else {
                        let result = inner.end_returned(result);
                        inner.finish(result);
                    }
                }
            }
        });

        let weak = Rc::downgrade(&inner);
        let url = url.to_owned();
        let error = Closure::new(move |event: Event| {
            if let Some(inner) = weak.upgrade()
                && !inner.panic_posted.replace(false)
            {
                inner.script_failed(ScriptExit::Running, |error| {
                    error.er_add(worker_error(&event, &url))
                });
            }
        });

        worker.set_onmessage(Some(message.as_ref().unchecked_ref()));
        worker.set_onerror(Some(error.as_ref().unchecked_ref()));
        *inner.transport.borrow_mut() = Some(WorkerTransport {
            worker,
            _message: message,
            _error: error,
        });

        *inner.retained.borrow_mut() = Some(inner.clone());

        Ok(Self {
            state: PhantomData,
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
    web_sys::Worker::new_with_options(url, options)
        .er_val(|exception| OpenWorkerErr::new(url, exception))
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

#[cfg(feature = "wasm_browser_worker_server")]
#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = console, js_name = warn)]
    fn console_warn(message: &str);
}

#[cfg(feature = "wasm_browser_worker_server")]
fn warn_server_feature() {
    use core::sync::atomic::{AtomicBool, Ordering};

    static WARNED: AtomicBool = AtomicBool::new(false);

    if !WARNED.swap(true, Ordering::Relaxed) {
        console_warn(
            "aktor: this module opens browser workers and also links server call bodies. \
             Build the page with wasm_browser_workers in its own Cargo invocation.",
        );
    }
}

fn cut_turn() -> WireFailure {
    let error = WorkerError::new(WorkerCause::Closed);
    WireFailure::from_tree(er_new!(error, crate::report::DEPENDENCY_STOPPED))
}
