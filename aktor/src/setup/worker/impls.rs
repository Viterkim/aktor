use super::*;
use crate::{
    setup::{group::SharedReady, impls::DEFAULT_CAPACITY},
    types::worker_start::Start,
};

impl<S: AktorWebWorkerContract> AktorWebWorkerNew<S> {
    /// How many awaited calls can wait in line, 64 when you don't say. The next one waits before it gets in line.
    pub fn capacity(self, capacity: usize) -> AktorWebWorkerConfigured<S> {
        AktorWebWorkerConfigured {
            setup: self,
            capacity,
        }
    }
}
impl<S: AktorWebWorkerContract> Launch<AktorGroup> for AktorWebWorkerNew<S> {
    type Inputs = ();
    type Given = <S::Start as Start>::Given<AktorWebWorker<S>>;
    type Err = <S::Start as Start>::Error;
    type Shape = <S::Start as Start>::Shape;
    type Ready = SharedReady<Self::Given>;

    const KIND: AktorExecution = AktorExecution::BrowserWebWorker;

    fn actor_name(&self) -> &str {
        &self.name
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        Ok(())
    }

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        self.launch_role::<()>(context, ())
    }

    fn launch_role<R: 'static>(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        self.capacity(DEFAULT_CAPACITY)
            .launch_role::<R>(context, ())
    }
}

impl<S: AktorWebWorkerContract> Launch<AktorGroup> for AktorWebWorkerConfigured<S> {
    type Inputs = ();
    type Given = <S::Start as Start>::Given<AktorWebWorker<S>>;
    type Err = <S::Start as Start>::Error;
    type Shape = <S::Start as Start>::Shape;
    type Ready = SharedReady<Self::Given>;

    const KIND: AktorExecution = AktorExecution::BrowserWebWorker;

    fn actor_name(&self) -> &str {
        &self.setup.name
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        crate::impls::validate_capacity(self.capacity, usize::MAX)
    }

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        self.launch_role::<()>(context, ())
    }

    fn launch_role<R: 'static>(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        let worker = launch_worker::<S, R>(self, context)?;

        Ok(Box::pin(async move {
            worker.observe_ready().await?;
            let ready = opened(&worker)?;

            Ok(S::Start::give(worker, ready))
        }))
    }
}

shows! {
    [S: AktorWebWorkerContract] AktorWebWorkerNew<S> (actor =>
        name: actor.name,
        program: actor.program,
        stuck: actor.stuck
    );
    [S: AktorWebWorkerContract] AktorWebWorkerConfigured<S> (actor =>
        name: actor.setup.name,
        program: actor.setup.program,
        stuck: actor.setup.stuck,
        capacity: actor.capacity
    );
}
