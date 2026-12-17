use super::*;
use crate::{
    latest::{InstallSender, SendLatest, TypedSession},
    queue::latest::{self, AktorLatestResults, AktorLatestSender},
};
use core::ops::AsyncFnOnce;

type TaskSession<I, O> = latest::Session<Message, I, O>;

pub type AktorTaskResults<O> = AktorLatestResults<O>;

pub struct AktorTaskLatest<S, I, O, Fut> {
    sender: AktorLatestSender<I>,
    session: Arc<TaskSession<I, O>>,
    factory: fn(AktorTaskState<S>, I) -> Fut,
}

pin_project! {
    struct LatestJob<S, I, O, Fut> {
        session: Arc<TaskSession<I, O>>,
        factory: fn(AktorTaskState<S>, I) -> Fut,
        finished: bool,
        #[pin]
        state: CallState<I, Fut>,
    }
    impl<S, I, O, Fut> PinnedDrop for LatestJob<S, I, O, Fut> {
        fn drop(this: Pin<&mut Self>) {
            if !this.finished {
                this.session.lost();
            }
        }
    }
}

impl<S, I, O, Fut> LatestJob<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    fn message(
        session: Arc<TaskSession<I, O>>,
        factory: fn(AktorTaskState<S>, I) -> Fut,
    ) -> Message {
        super::impls::message(
            session.operation,
            Self {
                session,
                factory,
                finished: false,
                state: CallState::Done,
            },
        )
    }
}

impl<S, I, O, Fut> Job for LatestJob<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    type State = S;

    fn poll_job(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Owner<S>,
        hooks: &mut CallHooks<dyn Any>,
        operation: AktorOperation,
    ) -> Poll<AktorTaskState<S>> {
        let mut this = self.project();

        if let Some(state) = state {
            let Some(input) = this.session.begin() else {
                *this.finished = true;
                return Poll::Ready(state);
            };

            this.state.set(CallState::Queued { input });
            this.state
                .as_mut()
                .start(state, *this.factory, hooks, operation);
        }

        let (state, output) = core::task::ready!(this.state.poll(cx, owner, hooks, operation));

        *this.finished = true;
        this.session.end(output);

        Poll::Ready(state)
    }
}

impl<S, I, O, Fut> Clone for AktorTaskLatest<S, I, O, Fut> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            session: self.session.clone(),
            factory: self.factory,
        }
    }
}
impl<S, I, O, Fut> AktorTaskLatest<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    fn install_job(&self) {
        let factory = self.factory;
        self.session
            .message(|| Box::new(move |session| LatestJob::message(session, factory)));
    }
}
impl<S, I, O, Fut> InstallSender<I> for AktorTaskLatest<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    type Stored = AktorLatestSender<I>;

    fn install(self) -> Self::Stored {
        self.install_job();
        self.sender
    }
}
impl<S, I, O, Fut> SendLatest<I> for AktorTaskLatest<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    fn send(&self, input: I) {
        self.install_job();
        self.sender.send(input);
    }
}

impl<S: Send + 'static, I: Send + 'static, O: Send + 'static, Role, Wire>
    TypedSession<S, I, O, AktorTaskState<S>, Role, Wire> for &AktorTask<S, Role>
{
    type Sender<Fut> = AktorTaskLatest<S, I, O, Fut>;
    type Results = AktorTaskResults<O>;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        factory: fn(AktorTaskState<S>, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: Future<Output = (AktorTaskState<S>, O)>,
    {
        let (session, sender, results) = latest::Session::open(self.inner.clone(), operation, None);

        (
            AktorTaskLatest {
                sender,
                session,
                factory,
            },
            results,
        )
    }
}
