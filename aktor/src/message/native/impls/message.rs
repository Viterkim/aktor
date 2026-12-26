use super::super::*;

impl crate::serve::Mail for Message {
    type State = Box<dyn Any>;

    fn operation(&self) -> crate::operation::AktorOperation {
        self.operation
    }

    fn any(state: &mut Self::State) -> &mut dyn Any {
        &mut **state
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

    fn discard(mut self) {
        self.finished = true;
        self.job.close(self.reply);
    }

    fn leaves(queued: &crate::queue::mailbox::Queued<Self>) {
        queued.withdraw();
    }

    #[cfg(aktor_browser_threads)]
    fn twin(&self) -> Self {
        Self {
            operation: self.operation,
            job: self.job.clone(),
            finished: true,
            reply: self.reply,
        }
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        if self.finished {
            return;
        }

        // If the input's drop panics while we're already unwinding, the process aborts.
        if !std::thread::panicking() {
            self.job.close(self.reply);
        } else if let Err(secondary) = crate::panic::catch(|| self.job.close(self.reply)) {
            crate::owner_tasks::unwinding(secondary, Some(self.operation.caller));
        }
    }
}

shows! {
    [] Message (message => call: message.operation.name);
}
