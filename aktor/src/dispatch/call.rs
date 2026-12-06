use super::*;
use core::{
    ops::{Deref, DerefMut},
    pin::Pin,
    task::{Context, Poll},
};

/// State owned by a transport call while resolving its return type.
#[doc(hidden)]
pub struct OwnedState<S>(pub S);
impl<S> Deref for OwnedState<S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.0
    }
}
impl<S> DerefMut for OwnedState<S> {
    fn deref_mut(&mut self) -> &mut S {
        &mut self.0
    }
}

pin_project_lite::pin_project! {
    /// A direct call borrows state until its operation returns.
    #[doc(hidden)]
    pub struct Direct<F> {
        #[pin]
        future: F,
    }
}
impl<F> Direct<F> {
    pub fn new(future: F) -> Self {
        Self { future }
    }
}
impl<F, L, O> Future for Direct<F>
where
    F: Future<Output = (L, O)>,
{
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        self.project().future.poll(cx).map(|(_, output)| output)
    }
}

#[doc(hidden)]
pub trait ReadState<S: 'static, Role = (), Mode = ()> {
    type Lease: Deref<Target = S>;
}

#[doc(hidden)]
pub trait WriteState<S: 'static, Role = (), Mode = ()> {
    type Lease: DerefMut<Target = S>;
}

#[doc(hidden)]
pub trait ReadCall<S: 'static, I, O: 'static, Role = (), Mode = ()>:
    ReadState<S, Role, Mode>
{
    type Request<Fut>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
        function: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>;
}

#[doc(hidden)]
pub trait WriteCall<S: 'static, I, O: 'static, Role = (), Mode = ()>:
    WriteState<S, Role, Mode>
{
    type Request<Fut>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
        function: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>;
}

impl<'a, S: 'static, Role> ReadState<S, Role> for &'a S {
    type Lease = &'a S;
}
impl<'a, S: 'static, Role> ReadState<S, Role> for &'a mut S {
    type Lease = &'a mut S;
}
impl<'a, S: 'static, Role> WriteState<S, Role> for &'a mut S {
    type Lease = &'a mut S;
}

#[cfg(aktor_dedicated)]
impl<S: 'static, Role> ReadState<S, Role> for &Handle<S, Role> {
    type Lease = OwnedState<S>;
}
#[cfg(aktor_dedicated)]
impl<S: 'static, Role> WriteState<S, Role> for &Handle<S, Role> {
    type Lease = OwnedState<S>;
}

impl<S: 'static, I, O: 'static, Role> ReadCall<S, I, O, Role> for &S {
    type Request<Fut> = Direct<Fut>;

    fn dispatch<F, Fut>(
        self,
        _: Operation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Direct<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}
impl<S: 'static, I, O: 'static, Role> ReadCall<S, I, O, Role> for &mut S {
    type Request<Fut> = Direct<Fut>;

    fn dispatch<F, Fut>(
        self,
        _: Operation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Direct<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}
impl<S: 'static, I, O: 'static, Role> WriteCall<S, I, O, Role> for &mut S {
    type Request<Fut> = Direct<Fut>;

    fn dispatch<F, Fut>(
        self,
        _: Operation,
        _: F,
        input: I,
        factory: fn(Self::Lease, I) -> Fut,
    ) -> Direct<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}

#[cfg(aktor_dedicated)]
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> ReadCall<S, I, O, Role>
    for &Handle<S, Role>
{
    type Request<Fut> = Request<S, O>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        call_async(
            self,
            operation,
            async move |state: &mut S, input| function(state, input).await,
            input,
        )
    }
}
#[cfg(aktor_dedicated)]
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> WriteCall<S, I, O, Role>
    for &Handle<S, Role>
{
    type Request<Fut> = Request<S, O>;

    fn dispatch<F, Fut>(
        self,
        operation: Operation,
        function: F,
        input: I,
        _: fn(Self::Lease, I) -> Fut,
    ) -> Self::Request<Fut>
    where
        F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        call_async(self, operation, function, input)
    }
}

#[doc(hidden)]
pub trait CallOutput {
    type Output: 'static;
}
impl<L, O: 'static> CallOutput for (L, O) {
    type Output = O;
}
