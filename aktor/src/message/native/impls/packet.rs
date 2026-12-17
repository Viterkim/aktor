use super::super::*;
#[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
use crate::delivery::RemoteOutcome;
use crate::waker;

impl<S, F, I, O> Packet<S, F, I, O> {
    pub fn new(function: F, input: I) -> Self {
        Self {
            state: PhantomData,
            #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
            admission: None,
            data: Mutex::new(Data {
                function: Some((function, input)),
                completion: Completion::Waiting(None),
            }),
        }
    }

    pub fn finish(&self, output: Result<O, CallLoss>) {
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
    ) -> Poll<Result<O, CallLoss>> {
        let replacement;
        let mut data = self.data.lock();

        if let Completion::Waiting(waiting) = &data.completion {
            if waiting
                .as_ref()
                .is_some_and(|waiting| waker::same(waiting, waker))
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
impl<S, F, I, O> Drop for Packet<S, F, I, O> {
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
impl<S, F: Send, I: Send, O: Send> Answer<O> for Packet<S, F, I, O> {
    fn try_take(&self) -> Option<Result<O, CallLoss>> {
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

    fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<O, CallLoss>> {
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

impl<S: 'static, F, I, O> Job for Packet<S, F, I, O>
where
    F: for<'s> core::ops::AsyncFnOnce(&'s mut S, I) -> O + Send,
    I: Send,
    O: Send,
{
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut crate::operation::hooks::CallHooks<dyn Any>,
        operation: crate::operation::AktorOperation,
        reply: bool,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let state = state.downcast_mut::<S>().unwrap_or_else(|| consumed());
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
        #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
        let discarded = function.is_some();

        let finish = || {
            if !reply {
                return;
            }

            #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
            {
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
            #[cfg(not(all(feature = "remote", unix, not(target_family = "wasm"))))]
            self.finish(Err(()));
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
