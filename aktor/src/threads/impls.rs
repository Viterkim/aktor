use super::*;
use crate::{AktorJobOutput, AktorPhase, report::report_late_panic};
use core::{
    pin::Pin,
    task::{Context, Poll, ready},
};

#[allow(non_snake_case)]
impl<E: Send + 'static, H: AktorHandOver> AktorThreadBody<E, H> {
    pub fn Blocking<O, Form>(body: impl FnOnce(H, AktorThreadStop) -> O + Send + 'static) -> Self
    where
        O: AktorJobOutput<Form, Value = (), Err = E>,
    {
        Self::new(true, async move |handed, stop| body(handed, stop))
    }

    pub fn EventLoop<O, Form>(
        body: impl AsyncFnOnce(H, AktorThreadStop) -> O + Send + 'static,
    ) -> Self
    where
        O: AktorJobOutput<Form, Value = (), Err = E>,
    {
        Self::new(false, body)
    }

    fn new<O, Form>(
        blocking: bool,
        body: impl AsyncFnOnce(H, AktorThreadStop) -> O + Send + 'static,
    ) -> Self
    where
        O: AktorJobOutput<Form, Value = (), Err = E>,
    {
        let stop = AktorThreadStop {
            state: Arc::new(Stop {
                blocking,
                stopping: AtomicBool::new(false),
                sleeping: AtomicU32::new(sleep::AWAKE),
                changed: Arc::default(),
            }),
        };
        let failure = Arc::new(lock::Mutex::new(None));
        let stopping = stop.clone();
        let failed = failure.clone();

        let job = Job {
            run: Box::new(move |handed| {
                Box::pin(async move {
                    let handed = match H::from_array(handed) {
                        Ok(handed) => handed,
                        Err(error) => return Err(error.er_report().into()),
                    };

                    if let Err(error) = body(handed, stopping).await.into_job() {
                        *failed.guard() = Some(error);
                        return Ok(true);
                    }

                    Ok(false)
                })
            }),
            stop,
        };

        Self {
            hand_over: PhantomData,
            job,
            failure,
        }
    }
}

impl AktorThreadStop {
    pub fn is_stopping(&self) -> bool {
        self.state.stopping.load(Ordering::Acquire)
    }

    pub async fn stopped(&self) {
        let changed = Event::listen(&self.state.changed);

        poll_fn(|cx| {
            changed.register(cx);
            if self.is_stopping() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// `None` when the thread should stop, and your future is dropped.
    pub async fn until_stopped<F: Future>(&self, wait: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            _ = self.stopped() => None,
            value = wait => Some(value),
        }
    }
}

impl ThreadControl {
    pub fn closed(&self) -> AktorThreadClosed {
        AktorThreadClosed {
            promise: runtime::closed(&self.worker),
            wait: None,
        }
    }

    pub fn ended(&self) -> AktorThreadClosed {
        AktorThreadClosed {
            promise: runtime::ended(&self.worker),
            wait: None,
        }
    }

    pub fn stop(&self) -> bool {
        let cancelled = cancel(self.job);
        let state = &self.stop.state;
        if state.stopping.swap(true, Ordering::SeqCst) {
            return cancelled;
        }

        if cancelled {
            runtime::cancel(&self.worker);
        }

        let index = state.sleeping.load(Ordering::SeqCst);
        if index != sleep::AWAKE {
            sleep::wake(index);
        }

        state.changed.notify(|payload| {
            report_late_panic(None, AktorPhase::Background, payload);
        });
        cancelled
    }
}

impl<E: 'static> Monitor<E> {
    pub fn owner(&self) -> AktorThreadOwner {
        AktorThreadOwner {
            thread: self.thread.clone(),
        }
    }

    pub fn watch(
        self,
        name: String,
        on_result: impl FnOnce(Result<(), (AktorThreadError<E>, String)>) + 'static,
    ) {
        spawn_local(async move {
            let outcome = self.outcome().await;
            on_result(outcome.into_result(name));
            self.retire().await;
        });
    }

    pub async fn outcome(&self) -> Outcome<E> {
        let exited = JsFuture::from(runtime::finished(&self.thread.worker)).await;

        // An import can fail after the owner was dropped. We still own the unopened job.
        let never_entered = remove(self.thread.job);
        let failure = self.failure.guard().take();

        let error = runtime::take_outcome(&self.thread.worker);
        let destroyed = if error.is_undefined() {
            Ok(())
        } else {
            Err(er_new!(BrowserThreadErr::destroy(error)))
        };

        Outcome {
            never_entered,
            failure,
            exited: exited.map(|_| ()).er_val(BrowserThreadErr::exited),
            destroyed,
        }
    }

    pub async fn retire(self) {
        self.thread.ended().await;

        // A browser error can reach the parent while the body is still running.
        let late = self.failure.guard().take();
        if let Some((_, report)) = late {
            runtime::late_error(&self.thread.worker, &report);
        }

        runtime::observed(&self.thread.worker);
        drop(self.stop);
    }
}

#[derive(Er)]
struct WorkerErr {
    name: String,
}
impl<E: 'static> Outcome<E> {
    pub fn into_result(self, name: String) -> Result<(), (AktorThreadError<E>, String)> {
        let Some((error, report)) = self.failure else {
            er_all!(|| WorkerErr::new(name), [self.exited, self.destroyed])
                .er(AktorThreadError::failed)?;
            return Ok(());
        };

        let worker = WorkerErr::new(name)
            .er_save("body", report)
            .er_add([self.exited, self.destroyed]);

        er_bail!(AktorThreadError::Application(error), worker);
    }
}

impl AktorThreadOwner {
    pub fn close_now(&self) -> AktorThreadClosed {
        self.thread.stop();
        self.wait_until_closed()
    }

    pub(crate) async fn stopped(&self) {
        self.thread.stop.stopped().await;
    }

    pub fn wait_until_closed(&self) -> AktorThreadClosed {
        self.thread.closed()
    }

    pub(crate) fn draining(&self) -> Vec<String> {
        runtime::draining(&self.thread.worker)
            .iter()
            .filter_map(|name| name.as_string())
            .collect()
    }

    pub(crate) fn on_error(
        &self,
        record: impl Fn(JsValue, bool) + 'static,
    ) -> Closure<dyn FnMut(JsValue, bool) -> bool> {
        let job = self.thread.job;
        let callback =
            Closure::<dyn FnMut(JsValue, bool) -> bool>::new(move |error, destruction| {
                // A worker that couldn't load its script will never send a finish message.
                if cancel(job) {
                    return false;
                }

                record(error, destruction);
                true
            });

        runtime::on_error(&self.thread.worker, &callback);
        callback
    }

    pub(crate) fn cancel_start(&self) {
        if cancel(self.thread.job) {
            runtime::cancel(&self.thread.worker);
        }
    }

    pub(crate) fn abort(&self) {
        cancel(self.thread.job);
        runtime::cancel(&self.thread.worker);
    }

    pub(crate) fn retirement_received(&self) -> bool {
        runtime::retired(&self.thread.worker)
    }
}
impl Drop for AktorThreadOwner {
    fn drop(&mut self) {
        self.thread.stop();
    }
}

impl Future for AktorThreadClosed {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Self { promise, wait } = self.get_mut();
        let wait = wait.get_or_insert_with(|| JsFuture::from(promise.clone()));

        match ready!(Pin::new(wait).poll(cx)) {
            Ok(_) => Poll::Ready(()),
            Err(error) => wasm_bindgen::throw_val(error),
        }
    }
}
impl From<AktorThreadClosed> for js_sys::Promise {
    fn from(closed: AktorThreadClosed) -> Self {
        closed.promise
    }
}
