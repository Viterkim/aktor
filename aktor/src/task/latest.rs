use super::*;
use crate::{
    latest::{InstallSender, SendLatest, TypedSession},
    queue::latest::{self, LatestResults, LatestSender},
};
use core::ops::AsyncFnOnce;

type TaskSession<S, I, O> = latest::Session<Message<S>, I, O>;

pub type AktorTaskResults<O> = LatestResults<O>;

/// Sends to a task actor's `latest` session. Sending or storing it checks that the operation's future is `Send`.
pub struct AktorTaskLatest<S, I, O, Fut> {
    sender: LatestSender<I>,
    session: Arc<TaskSession<S, I, O>>,
    factory: fn(AktorTaskState<S>, I) -> Fut,
}

pin_project! {
    /// Runs a task `latest` session's newest input against the lease.
    struct LatestJob<S, I, O, Fut> {
        session: Arc<TaskSession<S, I, O>>,
        factory: fn(AktorTaskState<S>, I) -> Fut,
        revision: u64,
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
        session: Arc<TaskSession<S, I, O>>,
        factory: fn(AktorTaskState<S>, I) -> Fut,
    ) -> Message<S> {
        Message {
            operation: session.operation,
            job: Box::pin(Self {
                session,
                factory,
                revision: 0,
                finished: false,
                state: CallState::Done,
            }),
        }
    }
}

impl<S, I, O, Fut> Job<S> for LatestJob<S, I, O, Fut>
where
    S: Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
    Fut: Future<Output = (AktorTaskState<S>, O)> + Send + 'static,
{
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        state: Option<AktorTaskState<S>>,
        owner: &Arc<Mutex<Option<S>>>,
        hooks: &mut CallHooks<S>,
        operation: Operation,
    ) -> Poll<Option<AktorTaskState<S>>> {
        let mut this = self.project();

        if let Some(state) = state {
            let Some((revision, input)) = this.session.begin() else {
                *this.finished = true;
                return Poll::Ready(Some(state));
            };

            *this.revision = revision;
            this.state.set(CallState::Queued { input });
            this.state
                .as_mut()
                .start(state, *this.factory, hooks, operation);
        }

        let (state, output) = core::task::ready!(this.state.poll(cx, owner, hooks, operation));

        *this.finished = true;
        this.session.end(*this.revision, output);

        Poll::Ready(Some(state))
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
    type Stored = LatestSender<I>;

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
        operation: Operation,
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
