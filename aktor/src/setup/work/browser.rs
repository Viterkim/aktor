use super::*;
use crate::setup::{arguments::LocalStart, closures::AktorEndCall, kind::BrowserLocal};
use alloc::boxed::Box;

impl<Work, Args, O, Form, End, EM> Launch<AktorGroup>
    for AktorWorkWithEnd<AktorWorkNew<BrowserLocal, Work, Args, Form>, End, EM>
where
    Work: LocalStart<Args, Output = O> + 'static,
    Args: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Value: SharedSend + 'static,
    O::Err: SharedSend + 'static,
    Form: 'static,
    WorkEnd<End>: AktorEndCall<(), EM, Err: 'static> + 'static,
    EM: 'static,
{
    type Inputs = Args;
    type Given = AktorWorkHandle<O::Value, O::Err>;
    type Err = Infallible;
    type Shape = crate::setup::CannotFail;
    type Ready = SharedReady<Self::Given, Infallible>;

    work_fields!(BrowserLocal);

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        inputs: Args,
    ) -> AktorLaunch<AktorGroup, Self> {
        let AktorWorkNew {
            name,
            kind,
            work,
            job,
        } = self.setup;
        let kill = context.group.killswitch();
        let caller = context.caller;
        let setup = AktorNew::<(), _, _, _, (EM, _)> {
            name,
            kind,
            start: AktorStart::Ready(async || ()),
            end: self.end,
        };
        let started = Launch::launch(setup, context, ())?;

        Ok(Box::pin(async move {
            let actor = started.await?;

            let (begin, gate) = oneshot::channel();
            let waiting = wait_begin(gate, kill.clone(), job);
            let run = async move {
                if !waiting.await {
                    return Ran(None);
                }

                Ran(Some(work.local_call(inputs).await))
            };

            let output = Slot::default();
            let retiring = kill.clone();
            let save = save(kill.clone(), output.clone(), move || retiring.retire_self());
            actor.admit_work(run, job, caller, save);
            kill.hold_work(begin);

            Ok(AktorWorkHandle::new(kill, output))
        }))
    }
}
