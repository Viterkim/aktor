use super::*;
use crate::{
    latest::Session,
    listener::Handle,
    operation::AktorOperation,
    queue::latest::{self, AktorLatestResults, AktorLatestSender},
};
use core::ops::AsyncFnOnce;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

struct LatestJob<S, I, O, F> {
    state: PhantomData<fn(S) -> S>,
    session: Arc<latest::Session<Message, I, O>>,
    function: Arc<Mutex<Option<F>>>,
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, F> Job for LatestJob<S, I, O, F>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
{
    fn run<'a>(
        &'a self,
        state: &'a mut dyn Any,
        hooks: &'a mut crate::operation::hooks::CallHooks<dyn Any>,
        operation: AktorOperation,
        _: bool,
    ) -> LocalFuture<'a, ()> {
        Box::pin(async move {
            let state = state.downcast_mut::<S>().unwrap_or_else(|| consumed());
            let Some(input) = self.session.begin() else {
                return;
            };

            let (input, function) = crate::panic::keep_during(input, || {
                hooks.before(state, operation);

                let function = self.function.lock().take().unwrap_or_else(|| consumed());
                let cloned = catch_unwind(AssertUnwindSafe(|| function.clone()));
                let previous = self.function.lock().replace(function);
                drop(previous);

                match cloned {
                    Ok(function) => function,
                    Err(payload) => resume_unwind(payload),
                }
            });
            let output = function(state, input).await;
            let (output, ()) = crate::panic::keep_during(output, || hooks.after(state, operation));
            self.session.end(output);
        })
    }

    fn close(&self, _: bool) {
        self.session.lost();
    }
}

impl<S: 'static, I: Send + 'static, O: Send + 'static, Role: 'static> Session<S, I, O, Role>
    for &Handle<S, Role>
{
    type Sender = AktorLatestSender<I>;
    type Results = AktorLatestResults<O>;

    fn session<F>(self, operation: AktorOperation, function: F) -> (Self::Sender, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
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
    type Sender<Fut> = <Self as Session<S, I, O, Role>>::Sender;
    type Results = <Self as Session<S, I, O, Role>>::Results;

    fn session<F, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        _: fn(Lease, I) -> Fut,
    ) -> (Self::Sender<Fut>, Self::Results)
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Clone + Send + 'static,
        Fut: core::future::Future<Output = (Lease, O)>,
    {
        Session::session(self, operation, function)
    }
}
