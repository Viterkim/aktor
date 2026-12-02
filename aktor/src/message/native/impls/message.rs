use super::super::*;
use futures_util::FutureExt;

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    feature = "bevy"
))]
impl<S> crate::serve::Mail<S> for Message<S> {
    type State = S;

    fn operation(&self) -> crate::operation::Operation {
        self.operation
    }

    async fn run<'a>(
        &'a mut self,
        state: &'a mut S,
        hooks: &'a mut crate::operation::hooks::CallHooks<S>,
    ) {
        self.job.run(state, hooks, self.operation, self.reply).await;
        self.finished = true;
    }
}

impl<S> Message<S> {
    pub async fn run(self, state: &mut S) {
        let mut hooks = crate::operation::hooks::CallHooks::NONE;
        self.run_with(state, &mut hooks).await;
    }

    pub async fn run_with(
        mut self,
        state: &mut S,
        hooks: &mut crate::operation::hooks::CallHooks<S>,
    ) {
        let outcome = std::panic::AssertUnwindSafe(async {
            self.job.run(state, hooks, self.operation, self.reply).await
        })
        .catch_unwind()
        .await;

        self.finished = true;

        if let Err(payload) = outcome {
            let mut failure = crate::panic::Failure {
                payload,
                later: Vec::new(),
            };

            if let Err(secondary) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.job.close(self.reply)
            })) {
                failure.push(secondary);
            }

            std::panic::resume_unwind(Box::new(failure));
        }
    }
}
impl<S> Drop for Message<S> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        // A call that panicked drops its message while unwinding. Closing wakes the caller, and a
        // panic from that wake would be a second one and take the process down.
        if !std::thread::panicking() {
            self.job.close(self.reply);
        } else if let Err(secondary) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.job.close(self.reply)))
        {
            crate::panic::dispose_secondary(secondary);
        }
    }
}
