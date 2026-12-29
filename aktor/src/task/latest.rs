use super::{impls::leased, *};
use crate::{
    latest::{InstallSender, SendLatest, TypedSession},
    message::body::{Body, Lend},
    queue::latest::{self, AktorLatestResults, AktorLatestSender},
};

type TaskSession<I, O> = latest::Session<Message, I, O>;

pub struct AktorTaskLatest<S, I, O, F, Fut> {
    sender: AktorLatestSender<I>,
    session: Arc<TaskSession<I, O>>,
    types: PhantomData<fn(S, F) -> Fut>,
}

struct LatestJob<S, I, O> {
    session: Arc<TaskSession<I, O>>,
    begin: Begin<S, I, O>,
    running: Mutex<Running<S, O>>,
}
impl<S: Send + 'static, I: Send + 'static, O: Send + 'static> Job for LatestJob<S, I, O> {
    fn poll(
        &self,
        cx: &mut Context<'_>,
        state: &mut dyn Any,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<()> {
        let mut running = lock(&self.running);
        let output = ready!(running.poll(
            cx,
            leased(state),
            self.begin,
            || self.session.begin(),
            hooks,
            operation,
        ));

        drop(running);
        if let Some(output) = output {
            self.session.end(output);
        }

        Poll::Ready(())
    }

    fn close(&self) {
        let running = lock(&self.running).0.take();
        let (running, ()) = crate::panic::keep_during(running, || self.session.lost());
        drop(running);
    }
}

fn install<S, I, O>(session: &TaskSession<I, O>, begin: Begin<S, I, O>)
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    session.install_message(|| {
        Box::new(move |session| {
            Message::new(
                session.operation,
                Arc::new(LatestJob {
                    session,
                    begin,
                    running: Mutex::new(Running(None)),
                }),
            )
        })
    });
}

impl<S, I, O, F, Fut> Clone for AktorTaskLatest<S, I, O, F, Fut> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            session: self.session.clone(),
            types: PhantomData,
        }
    }
}
impl<S, I, O, F, Fut> InstallSender<I> for AktorTaskLatest<S, I, O, F, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    F: Lend<AktorOnTaskState<S>, I, O>,
    Fut: Future<Output = (AktorOnTaskState<S>, O)> + Send + 'static,
{
    type Stored = AktorLatestSender<I>;

    #[inline(always)]
    fn install(self) -> Self::Stored {
        install(&self.session, F::lend::<Fut>);
        self.sender
    }
}
impl<S, I, O, F, Fut> SendLatest<I> for AktorTaskLatest<S, I, O, F, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    F: Lend<AktorOnTaskState<S>, I, O>,
    Fut: Future<Output = (AktorOnTaskState<S>, O)> + Send + 'static,
{
    #[inline(always)]
    fn send(&self, input: I) {
        install(&self.session, F::lend::<Fut>);
        self.sender.send(input);
    }
}

impl<S: Send + 'static, I: Send + 'static, O: Send + 'static, Role, Wire>
    TypedSession<S, I, O, AktorOnTaskState<S>, Role, Wire> for &AktorOnTask<S, Role>
{
    type Sender<F, Fut> = AktorTaskLatest<S, I, O, F, Fut>;
    type Results = AktorLatestResults<O>;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        let (session, sender, results) = latest::Session::open(self.inner.clone(), operation, None);

        (
            AktorTaskLatest {
                sender,
                session,
                types: PhantomData,
            },
            results,
        )
    }
}

shows! {
    [S, I, O, F, Fut] AktorTaskLatest<S, I, O, F, Fut>;
}
