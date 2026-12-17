use super::super::*;

#[cfg(any(
    all(
        any(feature = "tokio", feature = "std_thread"),
        not(target_family = "wasm")
    ),
    feature = "bevy"
))]
impl crate::serve::Mail for Message {
    type State = Box<dyn Any>;

    fn operation(&self) -> crate::operation::AktorOperation {
        self.operation
    }

    async fn run<'a>(
        &'a mut self,
        state: &'a mut Self::State,
        hooks: &'a mut crate::operation::hooks::CallHooks<dyn Any>,
    ) {
        self.job
            .run(&mut **state, hooks, self.operation, self.reply)
            .await;
        self.finished = true;
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        // If the caller's waker panics while we're already unwinding, the process aborts.
        if !std::thread::panicking() {
            self.job.close(self.reply);
        } else if let Err(secondary) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.job.close(self.reply)))
        {
            crate::panic::dispose_secondary(secondary);
        }
    }
}
