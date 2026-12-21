use super::super::*;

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
            if let Some(active) = crate::owner_tasks::native_stopping() {
                active
                    .owner
                    .unwinding(secondary, Some(self.operation.caller));
            } else {
                crate::panic::dispose_secondary(secondary);
            }
        }
    }
}
