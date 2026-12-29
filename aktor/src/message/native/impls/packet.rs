use super::super::*;
use crate::lock::lock;

impl<Call, O> Packet<Call, O> {
    pub fn new(run: Run<Call, O>, call: Call) -> Self {
        Self {
            run,
            #[cfg(aktor_remote)]
            admission: None,
            call: Mutex::new(Some(call)),
            completion: Completion::default(),
        }
    }
}
impl<Call, O> Drop for Packet<Call, O> {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(call) = self.call.get_mut().take()
            && let Err(payload) = crate::panic::catch(|| drop(call))
        {
            crate::owner_tasks::unwinding(payload, None);
        }
    }
}
impl<Call: Send, O: Send> Answer<O, CallLoss> for Packet<Call, O> {
    fn completion(&self) -> &Completion<O, CallLoss> {
        &self.completion
    }
}
impl<Call, O> Answers<O> for Packet<Call, O> {
    fn answer(&self, output: O) {
        self.completion.finish(Ok(output));
    }
}

impl<Call: Send, O: Send> Job for Packet<Call, O> {
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut crate::operation::hooks::CallHooks<dyn Any>,
        operation: crate::operation::AktorOperation,
        reply: bool,
    ) -> LocalFuture<'a, ()> {
        let call = lock(&self.call).take().unwrap_or_else(|| consumed());
        let around = Around {
            hooks: hooks.around(),
            operation,
            answer: reply.then_some(self),
        };

        (self.run)(state, call, around)
    }

    fn close(&self, reply: bool) {
        let call = lock(&self.call).take();

        if reply {
            #[cfg(aktor_remote)]
            {
                let outcome = if call.is_some() {
                    AktorDeliveryOutcome::NeverRan
                } else {
                    AktorDeliveryOutcome::MayHaveRun
                };
                let loss = self
                    .admission
                    .as_ref()
                    .and_then(|admission| admission.lost.get())
                    .cloned();
                self.completion.finish(Err((outcome, loss)));
            }
            #[cfg(not(aktor_remote))]
            self.completion.finish(Err(()));
        }
        drop(call);
    }
}
