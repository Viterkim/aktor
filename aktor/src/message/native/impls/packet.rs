use super::super::*;
use crate::delivery::RemoteOutcome;

impl<F, I, O> Packet<F, I, O> {
    pub fn new(function: F, input: I, admission: Option<Arc<crate::queue::Admission>>) -> Self {
        Self {
            admission,
            data: Mutex::new(Data {
                function: Some((function, input)),
                completion: Completion::Waiting(None),
            }),
        }
    }

    pub fn finish(&self, output: Result<O, crate::queue::CallLoss>) {
        let mut data = self.data.lock();

        match data.completion {
            Completion::Waiting(_) => {
                let old = std::mem::replace(&mut data.completion, Completion::Ready(output));

                drop(data);

                if let Completion::Waiting(Some(waker)) = old {
                    waker.wake();
                }
            }
            Completion::Ready(_) | Completion::Abandoned | Completion::Consumed => {
                drop(data);
                drop(output);
            }
        }
    }

    pub fn poll_with(
        &self,
        waker: &Waker,
        clone: impl FnOnce(&Waker) -> Waker,
    ) -> Poll<Result<O, crate::queue::CallLoss>> {
        let replacement;
        let mut data = self.data.lock();

        if let Completion::Waiting(waiting) = &data.completion {
            if waiting
                .as_ref()
                .is_some_and(|waiting| waiting.will_wake(waker))
            {
                return Poll::Pending;
            }

            drop(data);
            replacement = clone(waker);
            data = self.data.lock();

            if let Completion::Waiting(waiting) = &mut data.completion {
                let previous = waiting.replace(replacement);
                drop(data);
                drop(previous);
                return Poll::Pending;
            }
        }

        let old = std::mem::replace(&mut data.completion, Completion::Consumed);

        drop(data);

        match old {
            Completion::Ready(output) => Poll::Ready(output),
            Completion::Waiting(_) | Completion::Abandoned | Completion::Consumed => consumed(),
        }
    }
}
impl<F, I, O> Drop for Packet<F, I, O> {
    fn drop(&mut self) {
        let data = self.data.get_mut();
        if std::thread::panicking()
            && let Some((function, input)) = data.function.take()
        {
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(input);
            })) {
                crate::panic::dispose_secondary(payload);
            }
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(function);
            })) {
                crate::panic::dispose_secondary(payload);
            }
        }
    }
}
impl<F: Send, I: Send, O: Send> Answer<O> for Packet<F, I, O> {
    fn try_take(&self) -> Option<Result<O, crate::queue::CallLoss>> {
        let mut data = self.data.lock();

        match data.completion {
            Completion::Waiting(_) => return None,
            Completion::Ready(_) | Completion::Abandoned | Completion::Consumed => {}
        }

        let old = std::mem::replace(&mut data.completion, Completion::Consumed);

        drop(data);

        match old {
            Completion::Ready(output) => Some(output),
            Completion::Waiting(_) | Completion::Abandoned | Completion::Consumed => consumed(),
        }
    }

    fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<O, crate::queue::CallLoss>> {
        self.poll_with(cx.waker(), Waker::clone)
    }

    fn abandon(&self) {
        let old = {
            let mut data = self.data.lock();
            std::mem::replace(&mut data.completion, Completion::Abandoned)
        };

        drop(old);
    }
}

impl<S, F, I, O> Job<S> for Packet<F, I, O>
where
    F: for<'s> core::ops::AsyncFnOnce(&'s mut S, I) -> O + Send,
    I: Send,
    O: Send,
{
    fn run<'a>(
        &'a self,
        state: &'a mut S,
        hooks: &'a mut crate::operation::hooks::CallHooks<S>,
        operation: crate::operation::Operation,
        reply: bool,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let function = self.data.lock().function.take();
            if let Some((function, input)) = function {
                let (function, (input, ())) = crate::panic::keep_during(function, || {
                    crate::panic::keep_during(input, || hooks.before(state, operation))
                });

                let output = function(state, input).await;

                let (output, ()) =
                    crate::panic::keep_during(output, || hooks.after(state, operation));
                if reply {
                    self.finish(Ok(output));
                }
            }
        })
    }

    fn close(&self, reply: bool) {
        let function = self.data.lock().function.take();
        let discarded = function.is_some();
        let finish = || {
            if reply {
                let error = if discarded {
                    RemoteOutcome::Discarded
                } else {
                    RemoteOutcome::OutcomeUnknown
                };
                self.finish(Err((
                    error,
                    self.admission.as_ref().and_then(|a| a.lost.get().cloned()),
                )));
            }
        };

        if let Some((function, input)) = function {
            let (function, ()) = crate::panic::keep_during(function, || {
                let (input, ()) = crate::panic::keep_during(input, finish);
                drop(input);
            });
            drop(function);
        } else {
            finish();
        }
    }
}
