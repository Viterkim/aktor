use super::*;
use crate::setup::closures::{AktorCleanupCallback, AktorCleanupSync, AktorEndCall};
#[cfg(all(aktor_dedicated, feature = "tokio"))]
use crate::setup::closures::{AktorEndFuture, AktorSendEnd};
use crate::setup::role::Bind;
#[cfg(aktor_dedicated)]
use crate::setup::{arguments::CallStart, kind};
#[cfg(aktor_dedicated)]
use core::future::Future;

impl<Kind: AktorMode, Work, Args, E> AktorWorkNew<Kind, Work, Args, E> {
    /// Run cleanup when the owner stops, even if the work got cut short.
    pub fn end<F, EM>(self, end: F) -> AktorWorkWithEnd<Self, F, EM> {
        AktorWorkWithEnd {
            setup: self,
            end: WorkEnd(end),
        }
    }
}

bare!(
    [Kind, Work, Args, E]
    AktorWorkNew<Kind, Work, Args, E> => AktorWorkWithEnd<AktorWorkNew<Kind, Work, Args, E>, (), AktorNoCleanup>,
    setup => setup.end(())
);

impl AktorEndCall<(), AktorNoCleanup> for WorkEnd<()> {
    type Error = Infallible;

    async fn run_typed(self, (): ()) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
impl<F, O, E> AktorEndCall<(), AktorCleanupSync<E>> for WorkEnd<F>
where
    F: FnOnce() -> O,
    O: AktorJobOutput<E, Value = ()>,
{
    type Error = E;

    async fn run_typed(self, (): ()) -> Result<(), (E, String)> {
        (self.0)().into_job()
    }
}
impl<F, O, E> AktorEndCall<(), AktorCleanupCallback<E>> for WorkEnd<F>
where
    F: AsyncFnOnce() -> O,
    O: AktorJobOutput<E, Value = ()>,
{
    type Error = E;

    async fn run_typed(self, (): ()) -> Result<(), (E, String)> {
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
impl<F, O, E: 'static> AktorSendEnd<(), AktorCleanupSync<E>> for WorkEnd<F>
where
    F: FnOnce() -> O + Send + 'static,
    O: AktorJobOutput<E, Value = ()>,
{
    fn finish(self, (): ()) -> AktorEndFuture {
        let end = move |()| (self.0)().into_job();
        AktorSendEnd::<(), AktorCleanupSync<E>>::finish(end, ())
    }
}
#[cfg(all(aktor_dedicated, feature = "tokio"))]
impl<F, Fut, O, E: 'static> AktorSendEnd<(), AktorCleanupCallback<E>> for WorkEnd<F>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = O> + Send + 'static,
    O: AktorJobOutput<E, Value = ()> + 'static,
{
    fn finish(self, (): ()) -> AktorEndFuture {
        let end = move |()| async move { (self.0)().await.into_job() };
        AktorSendEnd::<(), AktorCleanupCallback<E>>::finish(end, ())
    }
}

impl WorkOutput<Infallible> for () {
    type Product = ();

    fn product(job: Result<(), Infallible>) {
        match job {
            Ok(()) => {}
            Err(never) => match never {},
        }
    }
}
impl<T: RunnerSend + 'static, E: RunnerSend + 'static, X: Into<(E, String)>> WorkOutput<E>
    for Result<T, X>
{
    type Product = Result<T, E>;

    fn product(job: Result<T, E>) -> Self::Product {
        job
    }
}

impl<E, O: AktorJobOutput<E>> AktorJobOutput<E> for Ran<O> {
    type Value = Option<O::Value>;

    fn into_job(self) -> Result<Option<O::Value>, (E, String)> {
        match self.0 {
            Some(output) => output.into_job().map(Some),
            None => Ok(None),
        }
    }
}

impl<P: RunnerSend + 'static> Product for WorkProduct<P> {
    type Output = P;

    fn take(self, _: Token) -> Option<P> {
        self.product.lock().take()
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
        impl<Work, Args, Fut, O, E, End, EM> Member
            for AktorWorkWithEnd<AktorWorkNew<kind::$kind, Work, Args, E>, End, EM>
        where
            Work: CallStart<Args, Future = Fut> + Send + 'static,
            Args: Send + 'static,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: WorkOutput<E> + 'static,
            E: 'static,
            WorkEnd<End>: $end + Send + 'static,
            EM: 'static,
        {
            type Inputs = Args;
            type Dependency = crate::$handle<()>;
            type Membership = AktorWorkNew<kind::$kind, Work, Args, E>;
            type Group = AktorGroup;
            type Handles = Working<Self::Dependency, WorkProduct<O::Product>>;
            type Pending = Self::Handles;
            type Opened = ();
            type Error = Infallible;
        }

        impl<Work, Args, Fut, O, E, End, EM> Launch
            for AktorWorkWithEnd<AktorWorkNew<kind::$kind, Work, Args, E>, End, EM>
        where
            Work: CallStart<Args, Future = Fut> + Send + 'static,
            Args: Send + 'static,
            Fut: Future<Output = O> + 'static $(+ $send)?,
            O: WorkOutput<E> + 'static,
            E: 'static,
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

                let setup = AktorNew::<(), _, _, _, (EM, Infallible)> {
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
                            save(kill, slot, O::product, crate::owner_tasks::aktor_retire),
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
