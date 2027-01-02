use super::*;
use crate::AktorOutput;
#[cfg(all(aktor_browser_local, not(aktor_browser_threads)))]
use crate::setup::task_setup::TaskResult;
#[cfg(aktor_browser_local)]
use crate::setup::work::browser;
#[cfg(aktor_dedicated)]
use crate::setup::work::native;
#[cfg(aktor_threads)]
use crate::setup::{
    task_setup::Plain,
    work::{
        AsyncBody,
        impls::{local_body, managed},
    },
};
use crate::{AktorStopping, setup::work::impls::box_result};
#[cfg(aktor_browser_threads)]
use crate::{setup::work::threads, threads::Place};
use alloc::boxed::Box;

#[cfg(aktor_threads)]
impl<Body, Out, Form> AktorTaskPlace<Body, Out, Out, Form, Plain<Form>> for Task
where
    Body: FnOnce(AktorStopping) -> Out + Send + 'static,
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    #[cfg(aktor_dedicated)]
    const EXECUTION: AktorExecution = AktorExecution::Task;
    #[cfg(aktor_browser_threads)]
    const EXECUTION: AktorExecution = AktorExecution::BrowserShared;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let inside = running.work().clone();
        let body = Box::new(move || box_result(body(AktorStopping::of(inside))));
        managed(running, body)
    }
}

#[cfg(all(aktor_browser_local, not(aktor_browser_threads)))]
impl<Body, R, Out, Form, Mode> AktorTaskPlace<Body, R, Out, Form, Mode> for Task
where
    Body: FnOnce(AktorStopping) -> R + 'static,
    R: TaskResult<Mode, Output = Out, Future: 'static>,
    Out: AktorOutput<Form, Value: 'static, Err: 'static>,
{
    const EXECUTION: AktorExecution = AktorExecution::BrowserLocal;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let stop = AktorStopping::of(running.work().clone());
        let body = async move { box_result(body(stop).into_future().await) };
        browser::task(running, Box::pin(body))
    }
}

#[cfg(aktor_threads)]
impl<Body, Out, Form> AktorTaskPlace<Body, Out, Out, Form, Plain<Form>> for Thread
where
    Body: FnOnce(AktorStopping) -> Out + Send + 'static,
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    #[cfg(aktor_dedicated)]
    const EXECUTION: AktorExecution = AktorExecution::StdThread;
    #[cfg(aktor_browser_threads)]
    const EXECUTION: AktorExecution = AktorExecution::BrowserThread;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let inside = running.work().clone();
        let body = Box::new(move || box_result(body(AktorStopping::of(inside))));
        #[cfg(aktor_dedicated)]
        return native::dedicated(running, body);
        #[cfg(aktor_browser_threads)]
        threads::thread(running, body)
    }
}

#[cfg(aktor_dedicated)]
impl<Body, Fut, Out, Form> AktorTaskPlace<Body, Fut, Out, Form> for Task
where
    Body: FnOnce(AktorStopping) -> Fut + Send + 'static,
    Fut: Future<Output = Out> + Send + 'static,
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    const EXECUTION: AktorExecution = AktorExecution::Task;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let stop = AktorStopping::of(running.work().clone());
        let body = async move { box_result(body(stop).await) };
        native::pooled(running, Box::pin(body))
    }
}

#[cfg(aktor_browser_threads)]
impl<Body, Fut, Out, Form> AktorTaskPlace<Body, Fut, Out, Form> for Task
where
    Body: FnOnce(AktorStopping) -> Fut + Send + 'static,
    Fut: Future<Output = Out> + 'static,
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    const EXECUTION: AktorExecution = AktorExecution::BrowserShared;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let body = local_body(running.work().clone(), body);
        threads::pooled_async(running, body)
    }
}

#[cfg(aktor_tokio)]
impl<Body, Fut, Out, Form> AktorTaskPlace<Body, Fut, Out, Form> for Tokio
where
    Body: FnOnce(AktorStopping) -> Fut + Send + 'static,
    Fut: Future<Output = Out> + Send + 'static,
    Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    const EXECUTION: AktorExecution = AktorExecution::TokioTask;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let stop = AktorStopping::of(running.work().clone());
        let body = async move { box_result(body(stop).await) };
        native::task(running, self.0, Box::pin(body))
    }
}

#[cfg(aktor_threads)]
macro_rules! own_thread {
    ($kind:ty, $execution:ident, |$this:ident, $running:ident, $body:ident| $launch:expr) => {
        impl<Body, Fut, Out, Form> AktorTaskPlace<Body, Fut, Out, Form> for $kind
        where
            Body: FnOnce(AktorStopping) -> Fut + Send + 'static,
            Fut: Future<Output = Out> + 'static,
            Out: AktorOutput<Form, Value: Send + 'static, Err: Send + 'static>,
        {
            const EXECUTION: AktorExecution = AktorExecution::$execution;

            fn launcher(self, $running: Running, body: Body) -> Launcher {
                let $this = self;
                let $body: AsyncBody = local_body($running.work().clone(), body);
                $launch
            }
        }
    };
}
#[cfg(aktor_dedicated)]
own_thread!(Thread, StdThread, |_this, running, body| {
    native::dedicated_async(running, body)
});
#[cfg(aktor_browser_threads)]
own_thread!(Thread, BrowserThread, |_this, running, body| {
    threads::thread_async(running, Place::Own, body)
});
#[cfg(aktor_tokio)]
own_thread!(TokioThread, TokioThread, |_this, running, body| {
    native::thread_async(running, None, body)
});
#[cfg(aktor_tokio)]
own_thread!(TokioThreadOn, TokioThread, |this, running, body| {
    native::thread_async(running, Some(this.0), body)
});
#[cfg(aktor_browser_threads)]
own_thread!(BrowserShared, BrowserShared, |this, running, body| {
    threads::thread_async(running, Place::Shared(this.workers), body)
});

#[cfg(aktor_browser_local)]
impl<Body, Fut, Out, Form> AktorTaskPlace<Body, Fut, Out, Form> for BrowserLocal
where
    Body: FnOnce(AktorStopping) -> Fut + 'static,
    Fut: Future<Output = Out> + 'static,
    Out: AktorOutput<Form, Value: 'static, Err: 'static>,
{
    const EXECUTION: AktorExecution = AktorExecution::BrowserLocal;

    fn launcher(self, running: Running, body: Body) -> Launcher {
        let stop = AktorStopping::of(running.work().clone());
        let body = async move { box_result(body(stop).await) };
        browser::task(running, Box::pin(body))
    }
}
