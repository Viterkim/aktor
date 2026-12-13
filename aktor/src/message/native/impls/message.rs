use super::super::*;

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    feature = "bevy"
))]
impl<S> crate::serve::Mail<S> for Message<S> {
    type State = S;

    fn operation(&self) -> crate::operation::AktorOperation {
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

impl<S> Drop for Message<S> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        // Waking the caller while already unwinding would double panic and abort.
        if !std::thread::panicking() {
            self.job.close(self.reply);
        } else if let Err(secondary) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.job.close(self.reply)))
        {
            crate::panic::dispose_secondary(secondary);
        }
    }
}
