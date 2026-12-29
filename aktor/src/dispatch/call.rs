use super::*;
use core::{
    ops::{Deref, DerefMut},
    pin::Pin,
    task::{Context, Poll},
};

#[doc(hidden)]
#[derive(Debug)]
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
    #[doc(hidden)]
    #[derive(Debug)]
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
impl<F> crate::call::Request for Direct<F> {
    type Call<T, I> = Self;
    type Sent = Self;
    type Body = ();
}
impl<T, I, F> From<crate::call::Built<T, I, Self>> for Direct<F> {
    #[inline(always)]
    fn from(call: crate::call::Built<T, I, Self>) -> Self {
        call.request()
    }
}
impl<F, L, O> Future for Direct<F>
where
    F: Future<Output = (L, O)>,
{
    type Output = O;

    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O> {
        self.project().future.poll(cx).map(|(_, output)| output)
    }
}

#[doc(hidden)]
#[derive(Debug)]
pub enum OnHandle {}

#[doc(hidden)]
pub trait ReadState<S, Role = (), Mode = ()> {
    type Lease: Deref<Target = S>;
}

#[doc(hidden)]
pub trait WriteState<S, Role = (), Mode = ()> {
    type Lease: DerefMut<Target = S>;
}

#[doc(hidden)]
pub trait ReadCall<S, I, O, Role = (), Mode = ()>: ReadState<S, Role, Mode> {
    type Request<F, Fut>: crate::call::Request;

    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        factory: W,
    ) -> Self::Request<F, Fut>
    where
        S: 'static,
        I: 'static,
        O: 'static,
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>;
}

#[doc(hidden)]
pub trait WriteCall<S, I, O, Role = (), Mode = ()>: WriteState<S, Role, Mode> {
    type Request<F, Fut>: crate::call::Request;

    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        factory: W,
    ) -> Self::Request<F, Fut>
    where
        S: 'static,
        I: 'static,
        O: 'static,
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>;
}

impl<'a, S, Role> ReadState<S, Role> for &'a S {
    type Lease = &'a S;
}
impl<'a, S, Role> ReadState<S, Role> for &'a mut S {
    type Lease = &'a mut S;
}
impl<'a, S, Role> WriteState<S, Role> for &'a mut S {
    type Lease = &'a mut S;
}

#[cfg(aktor_threads)]
impl<S: 'static, Role> ReadState<S, Role, OnHandle> for &Handle<S, Role> {
    type Lease = OwnedState<S>;
}
#[cfg(aktor_threads)]
impl<S: 'static, Role> WriteState<S, Role, OnHandle> for &Handle<S, Role> {
    type Lease = OwnedState<S>;
}

impl<S, I, O, Role> ReadCall<S, I, O, Role> for &S {
    type Request<F, Fut> = Direct<Fut>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(self, _: AktorOperation, _: F, input: I, factory: W) -> Direct<Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}
impl<S, I, O, Role> ReadCall<S, I, O, Role> for &mut S {
    type Request<F, Fut> = Direct<Fut>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(self, _: AktorOperation, _: F, input: I, factory: W) -> Direct<Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}
impl<S, I, O, Role> WriteCall<S, I, O, Role> for &mut S {
    type Request<F, Fut> = Direct<Fut>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(self, _: AktorOperation, _: F, input: I, factory: W) -> Direct<Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Direct::new(factory(self, input))
    }
}

#[cfg(aktor_threads)]
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> ReadCall<S, I, O, Role, OnHandle>
    for &Handle<S, Role>
{
    type Request<F, Fut> = AktorRequest<S, O>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        message::call(self, operation, function, input)
    }
}
#[cfg(aktor_threads)]
impl<S: 'static, I: Send + 'static, O: Send + 'static, Role> WriteCall<S, I, O, Role, OnHandle>
    for &Handle<S, Role>
{
    type Request<F, Fut> = AktorRequest<S, O>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        function: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        message::call(self, operation, function, input)
    }
}
