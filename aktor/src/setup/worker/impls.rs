use super::*;

impl<C: crate::AktorWorkerContract> Member for AktorWorkerNew<C> {
    type Inputs = ();

    type Dependency = Self::Handles;
    type Membership = AktorGroupMember;
    type Group = AktorGroup;
    type Handles = AktorWorker<C>;
    type Error = C::StartError;
    type Opened = C::Ready;
    type Pending = Self::Handles;
}

impl<C: crate::AktorWorkerContract> Launch for AktorWorkerNew<C> {
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        match self.options.validate() {
            Ok(()) => Ok(()),
            Err(error) => Err(InvalidMember {
                name: &self.name,
                kind: AktorExecution::BrowserWebWorker,
                error,
            }),
        }
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        &self.name
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        pending.clone()
    }

    fn opened(
        _: GroupCreation,
        handle: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        let value = opened(&handle)?;
        Ok((handle, value))
    }

    fn begin(&self, _: GroupCreation, group: &mut AktorGroup) -> ErResult<(), AktorStartReason> {
        group.start().er_with(|err| err.start_reason())
    }

    fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> <Self as Member>::Handles {
        AktorWorker::closed(name, group.killswitch())
    }

    fn launch(self, context: AktorStartContext<AktorGroup>, (): ()) -> AktorLaunch<Self> {
        let id = context.group.killswitch().actor_id();
        let worker = launch_worker(self, context)?;
        let waiting = worker.clone();

        Ok((
            worker,
            Box::pin(async move { waiting.observe_ready().await }),
            alloc::vec![id],
        ))
    }
}
