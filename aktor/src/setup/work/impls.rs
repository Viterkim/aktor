use super::*;
use crate::setup::closures::{AktorCleanupCallback, AktorCleanupSync, AktorEndCall};
#[cfg(all(aktor_dedicated, feature = "tokio"))]
use crate::setup::closures::{AktorEndFuture, AktorSendEnd};
use crate::setup::run_cleanup;
#[cfg(aktor_dedicated)]
use crate::setup::{arguments::CallStart, kind};
#[cfg(aktor_dedicated)]
use alloc::boxed::Box;
#[cfg(aktor_dedicated)]
use core::future::Future;

impl<Kind: AktorMode, Work, Args, Form> AktorWorkNew<Kind, Work, Args, Form> {
    /// Run cleanup when the owner stops, even if the work got cut short.
    pub fn end<F, EM>(self, end: F) -> AktorWorkWithEnd<Self, F, EM> {
        AktorWorkWithEnd {
            setup: self,
            end: WorkEnd(end),
        }
    }
}

bare!(
    [Kind, Work, Args, Form]
    AktorWorkNew<Kind, Work, Args, Form> =>
        AktorWorkWithEnd<AktorWorkNew<Kind, Work, Args, Form>, (), AktorNoCleanup>,
    setup => setup.end(())
);

impl AktorEndCall<(), AktorNoCleanup> for WorkEnd<()> {
    type Err = Infallible;

    async fn run_typed(self, (): ()) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
impl<F, O, Form> AktorEndCall<(), AktorCleanupSync<Form>> for WorkEnd<F>
where
    F: FnOnce() -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Err = O::Err;

    async fn run_typed(self, (): ()) -> Result<(), (Self::Err, String)> {
        (self.0)().into_job()
    }
}
impl<F, O, Form> AktorEndCall<(), AktorCleanupCallback<Form>> for WorkEnd<F>
where
    F: AsyncFnOnce() -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Err = O::Err;

    async fn run_typed(self, (): ()) -> Result<(), (Self::Err, String)> {
        run_cleanup((self.0)()).await.into_job()
    }
}

#[cfg(all(aktor_dedicated, feature = "tokio"))]
impl AktorSendEnd<(), AktorNoCleanup> for WorkEnd<()> {
    fn finish(self, (): ()) -> AktorEndFuture {
        ().finish(())
    }
}
#[cfg(all(aktor_dedicated, feature = "tokio"))]
impl<F, O, Form> AktorSendEnd<(), AktorCleanupSync<Form>> for WorkEnd<F>
where
    F: FnOnce() -> O + Send + 'static,
    O: AktorJobOutput<Form, Value = ()> + 'static,
    O::Err: 'static,
{
    fn finish(self, (): ()) -> AktorEndFuture {
        let end = move |()| (self.0)();
        AktorSendEnd::<(), AktorCleanupSync<Form>>::finish(end, ())
    }
}
#[cfg(all(aktor_dedicated, feature = "tokio"))]
impl<F, Fut, O, Form> AktorSendEnd<(), AktorCleanupCallback<Form>> for WorkEnd<F>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = O> + Send + 'static,
    O: AktorJobOutput<Form, Value = ()> + 'static,
    O::Err: 'static,
{
    fn finish(self, (): ()) -> AktorEndFuture {
        let end = move |()| (self.0)();
        AktorSendEnd::<(), AktorCleanupCallback<Form>>::finish(end, ())
    }
}

impl<Form, O: AktorJobOutput<Form>> AktorJobOutput<Form> for Ran<O> {
    type Value = Option<O::Value>;
    type Err = O::Err;

    fn into_job(self) -> Result<Option<O::Value>, (O::Err, String)> {
        match self.0 {
            Some(output) => output.into_job().map(Some),
            None => Ok(None),
        }
    }
}

#[cfg(aktor_dedicated)]
macro_rules! working {
    ($kind:ident, $spawn:ident, $end:path $(, $send:ident)?) => {
        impl<Work, Args, Fut, O, Form, End, EM> Launch<AktorGroup>
            for AktorWorkWithEnd<AktorWorkNew<kind::$kind, Work, Args, Form>, End, EM>
        where
            Work: CallStart<Args, Future = Fut> + Send + 'static,
            Args: Send + 'static,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: AktorJobOutput<Form> + 'static,
            O::Value: SharedSend + 'static,
            O::Err: SharedSend + 'static,
            Form: 'static,
            WorkEnd<End>: $end + Send + 'static,
            EM: 'static,
        {
            type Inputs = Args;
            type Given = AktorWorkHandle<O::Value, O::Err>;
            type Err = Infallible;
            type Shape = crate::setup::CannotFail;
            type Ready = SharedReady<Self::Given, Infallible>;

            work_fields!(kind::$kind);

            fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<AktorGroup, Self> {
                let AktorWorkNew { name, kind, work, job } = self.setup;
                let output = Slot::default();
                let slot = output.clone();
                let (begin, gate) = oneshot::channel();
                let kill = context.group.killswitch();
                let saving = kill.clone();
                let waiting = wait_begin(gate, kill.clone(), job);
                let caller = context.caller;

                let setup = AktorNew::<(), _, _, _, (EM, _)> {
                    name,
                    kind,
                    start: AktorStart::Ready(move || async move {
                        let run = async move {
                            if !waiting.await {
                                return Ran(None);
                            }

                            Ran(Some(work.call(inputs).await))
                        };

                        crate::owner_tasks::$spawn(
                            run,
                            job,
                            caller,
                            save(saving, slot, crate::owner_tasks::aktor_retire),
                            crate::owner_tasks::Handover::WithReport,
                        );
                    }),
                    end: self.end,
                };
                let started = Launch::launch(setup, context, ())?;

                Ok(Box::pin(async move {
                    started.await?;
                    kill.hold_work(begin);

                    Ok(AktorWorkHandle::new(kill, output))
                }))
            }
        }
    };
}

#[cfg(all(feature = "tokio", aktor_dedicated))]
working!(
    TokioThread, spawn_local,
    crate::setup::closures::AktorEndCall<(), EM, Err: 'static>
);
#[cfg(all(feature = "std_thread", aktor_dedicated))]
working!(
    StdThread, spawn_local,
    crate::setup::closures::AktorEndCall<(), EM, Err: 'static>
);
#[cfg(all(feature = "tokio", aktor_dedicated))]
working!(
    TokioTask, spawn,
    crate::setup::closures::AktorSendEnd<(), EM>,
    Send
);
