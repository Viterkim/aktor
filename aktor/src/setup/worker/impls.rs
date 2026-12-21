use super::*;
use crate::setup::{CanFail, group::SharedReady};

impl<C: AktorWorkerContract> AktorWorkerNew<C> {
    /// For a contract with a `Ready` value. Its start gives you `(worker, ready)`.
    pub fn opened(self) -> AktorWorkerOpened<C> {
        AktorWorkerOpened(self)
    }
}

impl<C> Launch<AktorGroup> for AktorWorkerNew<C>
where
    C: AktorWorkerContract<Ready: AktorWorkerNoReady>,
{
    type Inputs = ();
    type Given = AktorWorker<C>;
    type Err = C::StartError;
    type Shape = CanFail;
    type Ready = SharedReady<Self::Given, C::StartError>;

    const KIND: AktorExecution = AktorExecution::BrowserWebWorker;

    fn actor_name(&self) -> &str {
        &self.name
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        self.options.validate()
    }

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        let opened = self.opened().launch(context, ())?;

        Ok(Box::pin(async move {
            let (worker, _) = opened.await?;
            Ok(worker)
        }))
    }
}

impl<C: AktorWorkerContract> Launch<AktorGroup> for AktorWorkerOpened<C> {
    type Inputs = ();
    type Given = (AktorWorker<C>, C::Ready);
    type Err = C::StartError;
    type Shape = CanFail;
    type Ready = SharedReady<Self::Given, C::StartError>;

    const KIND: AktorExecution = AktorExecution::BrowserWebWorker;

    fn actor_name(&self) -> &str {
        &self.0.name
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        self.0.options.validate()
    }

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        (): (),
    ) -> AktorLaunch<AktorGroup, Self> {
        let worker = launch_worker(self.0, context)?;

        Ok(Box::pin(async move {
            worker.observe_ready().await?;
            let value = opened(&worker)?;

            Ok((worker, value))
        }))
    }
}
