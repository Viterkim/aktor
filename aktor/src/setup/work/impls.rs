use super::*;
use crate::setup::closures::{AktorCleanupCallback, AktorCleanupSync, AktorEndCall};
#[cfg(all(aktor_dedicated, feature = "tokio"))]
use crate::setup::closures::{AktorEndFuture, AktorSendEnd};
use crate::setup::role::Bind;
#[cfg(aktor_dedicated)]
use crate::setup::{arguments::CallStart, kind};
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
    type Error = Infallible;

    async fn run_typed(self, (): ()) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
impl<F, O, Form> AktorEndCall<(), AktorCleanupSync<Form>> for WorkEnd<F>
where
    F: FnOnce() -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Error = O::Error;

    async fn run_typed(self, (): ()) -> Result<(), (Self::Error, String)> {
        (self.0)().into_job()
    }
}
impl<F, O, Form> AktorEndCall<(), AktorCleanupCallback<Form>> for WorkEnd<F>
where
    F: AsyncFnOnce() -> O,
    O: AktorJobOutput<Form, Value = ()>,
{
    type Error = O::Error;

    async fn run_typed(self, (): ()) -> Result<(), (Self::Error, String)> {
        (self.0)().await.into_job()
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
    O::Error: 'static,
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
    O::Error: 'static,
{
    fn finish(self, (): ()) -> AktorEndFuture {
        let end = move |()| async move { (self.0)().await };
        AktorSendEnd::<(), AktorCleanupCallback<Form>>::finish(end, ())
    }
}

impl<Form, O: AktorJobOutput<Form>> AktorJobOutput<Form> for Ran<O> {
    type Value = Option<O::Value>;
    type Error = O::Error;

    fn into_job(self) -> Result<Option<O::Value>, (O::Error, String)> {
        match self.0 {
            Some(output) => output.into_job().map(Some),
            None => Ok(None),
        }
    }
}

impl<T: RunnerSend + 'static, E: RunnerSend + 'static> Product for WorkProduct<T, E> {
    type Output = T;
    type Error = E;

    fn take(self, _: Token) -> Result<Option<T>, E> {
        lock(&self.product).take().transpose()
    }
}

impl<H: Bind<R>, P, R> Bind<R> for Working<H, P> {
    type Handle = Working<H, P, H::Handle>;

    fn bind(self) -> Self::Handle {
        Working {
            actor: self.actor,
            committed: self.committed,
            product: self.product,
            bind: H::bind,
        }
    }
}

impl<H, P: Product, Bound> RunnerMember for Working<H, P, Bound>
where
    Bound: RunnerMember<Actor = Bound, Calls = AktorRunnerHandle<Bound>, Product = ()>,
{
    type Actor = Bound;
}
impl<H, P: Product, Bound> Membership for Working<H, P, Bound>
where
    Bound: RunnerMember<Actor = Bound, Calls = AktorRunnerHandle<Bound>, Product = ()>,
{
    type Calls = AktorRunnerHandle<Bound>;
    type Product = P;

    fn member(self, token: Token) -> (Self::Calls, Self::Product) {
        if let Some(committed) = self.committed {
            let _ = committed.send(());
        }

        ((self.bind)(self.actor).member(token).0, self.product)
    }
}

#[cfg(aktor_dedicated)]
macro_rules! working {
    ($kind:ident, $handle:ident, $spawn:ident, $end:path $(, $send:ident)?) => {
        impl<Work, Args, Fut, O, Form, End, EM> Member
            for AktorWorkWithEnd<AktorWorkNew<kind::$kind, Work, Args, Form>, End, EM>
        where
            Work: CallStart<Args, Future = Fut> + Send + 'static,
            Args: Send + 'static,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: AktorJobOutput<Form> + 'static,
            O::Value: RunnerSend + 'static,
            O::Error: RunnerSend + 'static,
            Form: 'static,
            WorkEnd<End>: $end + Send + 'static,
            EM: 'static,
        {
            type Inputs = Args;
            type Dependency = crate::$handle<()>;
            type Membership = AktorWorkNew<kind::$kind, Work, Args, Form>;
            type Group = AktorGroup;
            type Handles = Working<Self::Dependency, WorkProduct<O::Value, O::Error>>;
            type Pending = Self::Handles;
            type Opened = ();
            type Error = Infallible;
        }

        impl<Work, Args, Fut, O, Form, End, EM> Launch
            for AktorWorkWithEnd<AktorWorkNew<kind::$kind, Work, Args, Form>, End, EM>
        where
            Work: CallStart<Args, Future = Fut> + Send + 'static,
            Args: Send + 'static,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: AktorJobOutput<Form> + 'static,
            O::Value: RunnerSend + 'static,
            O::Error: RunnerSend + 'static,
            Form: 'static,
            WorkEnd<End>: $end + Send + 'static,
            EM: 'static,
        {
            work_fields!(|group: &AktorGroup, name: &str| {
                crate::$handle::closed_handle(name, group.killswitch())
            });

            fn launch(self, context: AktorStartContext<AktorGroup>, inputs: Args) -> AktorLaunch<Self> {
                let AktorWorkNew { name, kind, work, job } = self.setup;
                let slot = Arc::new(Mutex::new(None));
                let product = WorkProduct { product: slot.clone() };
                let (committed, gate) = oneshot::channel();
                let kill = context.group.killswitch();
                let waiting = wait_commit(gate, kill.clone());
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
                            save(kill, slot, crate::owner_tasks::aktor_retire),
                            crate::owner_tasks::Handover::WithReport,
                        );
                    }),
                    end: self.end,
                };

                let (actor, started, owners) = Launch::launch(setup, context, ())?;
                let working = Working {
                    actor,
                    committed: Some(committed),
                    product,
                    bind: core::convert::identity,
                };

                Ok((working, started, owners))
            }
        }
    };
}

#[cfg(all(feature = "tokio", aktor_dedicated))]
working!(
    TokioThread, Aktor, spawn_local,
    crate::setup::closures::AktorEndCall<(), EM, Error: 'static>
);
#[cfg(all(feature = "std_thread", aktor_dedicated))]
working!(
    StdThread, Aktor, spawn_local,
    crate::setup::closures::AktorEndCall<(), EM, Error: 'static>
);
#[cfg(all(feature = "tokio", aktor_dedicated))]
working!(
    TokioTask, AktorTask, spawn,
    crate::setup::closures::AktorSendEnd<(), EM>,
    Send
);
