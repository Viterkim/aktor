use super::*;
use crate::{
    AktorExecution,
    local::{self, AktorLocal},
    setup::{
        arguments::LocalStart, closures::AktorEndCall, kind::BrowserLocal,
        local::closed_local_handle,
    },
};

impl<Work, Args, O, Form, End, EM> Member
    for AktorWorkWithEnd<AktorWorkNew<BrowserLocal, Work, Args, Form>, End, EM>
where
    Work: LocalStart<Args, Output = O> + 'static,
    Args: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Value: RunnerSend + 'static,
    O::Error: RunnerSend + 'static,
    Form: 'static,
    WorkEnd<End>: AktorEndCall<(), EM, Error: 'static> + 'static,
    EM: 'static,
{
    type Inputs = Args;
    type Dependency = AktorLocal<(), (), local::clock::Browser>;
    type Membership = AktorWorkNew<BrowserLocal, Work, Args, Form>;
    type Group = AktorGroup;
    type Handles = Working<Self::Dependency, WorkProduct<O::Value, O::Error>>;
    type Pending = Self::Handles;
    type Opened = ();
    type Error = Infallible;
}

impl<Work, Args, O, Form, End, EM> Launch
    for AktorWorkWithEnd<AktorWorkNew<BrowserLocal, Work, Args, Form>, End, EM>
where
    Work: LocalStart<Args, Output = O> + 'static,
    Args: 'static,
    O: AktorJobOutput<Form> + 'static,
    O::Value: RunnerSend + 'static,
    O::Error: RunnerSend + 'static,
    Form: 'static,
    WorkEnd<End>: AktorEndCall<(), EM, Error: 'static> + 'static,
    EM: 'static,
{
    work_fields!(|group, name| closed_local_handle(name, group, AktorExecution::BrowserLocal));

    fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<Self> {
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
        let (actor, ready, owners) = Launch::launch(setup, context, ())?;

        let (committed, gate) = oneshot::channel();
        let waiting = wait_commit(gate, kill.clone());
        let run = async move {
            if !waiting.await {
                return Ran(None);
            }

            Ran(Some(work.local_call(inputs).await))
        };

        let slot = Arc::new(Mutex::new(None));
        let product = WorkProduct {
            product: slot.clone(),
        };
        let retiring = kill.clone();
        let save = save(kill, slot, move || retiring.retire_self());
        actor.admit_work(run, job, caller, save);

        let working = Working {
            bind: core::convert::identity,
            actor,
            committed: Some(committed),
            product,
        };

        Ok((working, ready, owners))
    }
}
