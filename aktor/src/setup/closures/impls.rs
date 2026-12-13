use super::*;

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl<K, S: 'static, F, Fut> AktorIntervalShape<K, S, Leased> for F
where
    K: AktorMode<Interval<S> = dyn crate::task::hooks::AktorTaskInterval<S> + Send>,
    F: FnMut(crate::AktorTaskState<S>) -> Fut + Send + 'static,
    Fut: core::future::Future<Output = ()> + Send + 'static,
{
    fn boxed(
        self,
        _: super::super::seal::Token,
    ) -> Box<dyn crate::task::hooks::AktorTaskInterval<S> + Send> {
        Box::new(self)
    }
}

impl<K, S: 'static, F> AktorIntervalShape<K, S, Borrowed> for F
where
    K: AktorMode<Interval<S> = dyn AktorIntervalLogic<S> + Send>,
    F: for<'a> AsyncFnMut(&'a mut S) + Send + 'static,
{
    fn boxed(self, _: super::super::seal::Token) -> Box<dyn AktorIntervalLogic<S> + Send> {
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

impl<S, F> AktorIntervalLogic<S> for F
where
    F: for<'a> AsyncFnMut(&'a mut S),
{
    fn run<'a>(&'a mut self, state: &'a mut S) -> LocalFuture<'a, ()> {
        Box::pin(self(state))
    }
}

impl<T: ?Sized> EachHook<T> for () {
    fn boxed(self) -> Option<Box<T>> {
        None
    }
}

impl<S, F> EachHook<dyn FnMut(&mut S, AktorOperation) + Send> for F
where
    F: FnMut(&mut S, AktorOperation) + Send + 'static,
{
    fn boxed(self) -> Option<Box<dyn FnMut(&mut S, AktorOperation) + Send>> {
        Some(Box::new(self))
    }
}

impl<S, F> EachHook<dyn FnMut(&mut S, AktorOperation)> for F
where
    F: FnMut(&mut S, AktorOperation) + 'static,
{
    fn boxed(self) -> Option<Box<dyn FnMut(&mut S, AktorOperation)>> {
        Some(Box::new(self))
    }
}
