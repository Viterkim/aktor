use super::*;
use crate::{
    latest::Session,
    listener::Handle,
    lock::lock,
    operation::AktorOperation,
    panic::catch,
    queue::latest::{self, AktorLatestResults, AktorLatestSender},
};

struct LatestJob<S, I, O, F> {
    state: PhantomData<fn(S) -> S>,
    session: Arc<latest::Session<Message, I, O>>,
    function: Arc<Mutex<Option<F>>>,
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F> Job for LatestJob<S, I, O, F>
where
    F: Body<S, I, O> + Clone,
{
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut crate::operation::hooks::CallHooks<dyn Any>,
        operation: AktorOperation,
        _: bool,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let Some(input) = self.session.begin() else {
                return;
            };

            let (input, function) = crate::panic::keep_during(input, || {
                let function = lock(&self.function).take().unwrap_or_else(|| consumed());
                let cloned = catch(|| function.clone());
                let previous = lock(&self.function).replace(function);
                drop(previous);

                match cloned {
                    Ok(function) => function,
                    Err(payload) => crate::panic::resume(payload),
                }
            });
            let call = Packed::new(input, function.kept());
            let around = Around {
                hooks: hooks.around(),
                operation,
                answer: Some(&*self.session),
            };

            F::run(state, call, around).await;
        })
    }

    fn close(&self, _: bool) {
        self.session.lost();
    }

    #[cfg(aktor_remote)]
    fn belongs_to(&self, session: *const ()) -> bool {
        Arc::as_ptr(&self.session).cast::<()>() == session
    }
}

#[cfg(aktor_remote)]
impl<S, Role> Handle<S, Role> {
    pub fn cancel<O>(&self, results: &AktorLatestResults<O>) {
        let Some(session) = latest::cancel(results) else {
            return;
        };

        let waiting = self
            .inner
            .sender
            .withdraw_service(|message| message.job.belongs_to(session));
        drop(waiting);
    }

    pub fn refused_call(&self) -> crate::message::ForwardError {
        let crash = self.inner.admission.lost.get().cloned();
        crate::queue::forward((AktorDeliveryOutcome::NeverRan, crash))
    }
}

impl<I: Send + 'static, O: Send + 'static> Answers<O> for latest::Session<Message, I, O> {
    fn answer(&self, output: O) {
        self.end(output);
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role: 'static> Session<S, I, O, Role>
    for &Handle<S, Role>
{
    type Sender = AktorLatestSender<I>;
    type Results = AktorLatestResults<O>;

    fn open<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        let function = Arc::new(Mutex::new(Some(function)));
        let (_, sender, results) = latest::Session::open(
            self.inner.clone(),
            operation,
            Some(Box::new(move |session| Message {
                operation: session.operation,
                job: Arc::new(LatestJob {
                    state: PhantomData::<fn(S) -> S>,
                    session,
                    function: function.clone(),
                }),
                finished: false,
                reply: false,
            })),
        );

        (sender, results)
    }
}

impl<S, I, O, Lease, Role, Wire> crate::latest::TypedSession<S, I, O, Lease, Role, Wire>
    for &Handle<S, Role>
where
    Self: Session<S, I, O, Role>,
{
    type Sender<F, Fut> = <Self as Session<S, I, O, Role>>::Sender;
    type Results = <Self as Session<S, I, O, Role>>::Results;

    #[inline(always)]
    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
    ) -> (Self::Sender<F, Fut>, Self::Results)
    where
        F: Body<S, I, O> + Clone,
    {
        Session::open(self, operation, function)
    }
}
