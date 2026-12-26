use super::*;
#[cfg(feature = "local")]
use crate::setup::intervals::AktorLocalInterval;
#[cfg(aktor_threads)]
use crate::setup::thread::AktorThreadInterval;

#[cfg(aktor_task)]
impl<K, S: Send + 'static, F, Fut> AktorIntervalShape<K, S, Leased> for F
where
    K: AktorMode<Interval<S> = dyn crate::task::hooks::AktorTaskInterval<S> + Send>,
    F: FnMut(crate::AktorOnTaskState<S>) -> Fut + Send + 'static,
    Fut: core::future::Future<Output = ()> + Send + 'static,
{
    fn boxed(
        self,
        _: super::super::seal::Token,
    ) -> Box<dyn crate::task::hooks::AktorTaskInterval<S> + Send> {
        Box::new(self)
    }
}

impl<K, S: 'static, F> AktorIntervalShape<K, S, BorrowedHere> for F
where
    K: AktorMode<Interval<S> = dyn AktorIntervalLogic<S>>,
    F: for<'a> AsyncFnMut(&'a mut S) + 'static,
{
    fn boxed(self, _: super::super::seal::Token) -> Box<dyn AktorIntervalLogic<S>> {
        Box::new(self)
    }
}

#[cfg(feature = "local")]
impl<K, S: 'static, F> AktorIntervalShape<K, S, BorrowedLocal> for F
where
    K: AktorMode<Interval<S> = dyn AktorLocalInterval<S>>,
    F: for<'a> AsyncFnMut(&'a mut S) + 'static,
{
    fn boxed(self, _: super::super::seal::Token) -> Box<dyn AktorLocalInterval<S>> {
        Box::new(self)
    }
}

#[cfg(aktor_threads)]
impl<K, S: 'static, F> AktorIntervalShape<K, S, BorrowedThread> for F
where
    K: AktorMode<Interval<S> = dyn AktorThreadInterval<S> + Send>,
    F: for<'a> AsyncFnMut(&'a mut S) + Send + 'static,
{
    fn boxed(self, _: super::super::seal::Token) -> Box<dyn AktorThreadInterval<S> + Send> {
        Box::new(self)
    }
}

impl<S, F> AktorIntervalLogic<S> for F
where
    F: for<'a> AsyncFnMut(&'a mut S),
{
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()> {
        Box::pin(self(state))
    }
}
