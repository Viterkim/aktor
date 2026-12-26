use super::*;
use crate::{
    call::Names,
    dispatch::{OnHandle, ReadCall, ReadState, WriteCall, WriteState},
    message::body::Body,
};

impl<S: Send, Role> ReadState<S, Role, OnHandle> for &AktorOnTask<S, Role> {
    type Lease = AktorOnTaskState<S>;
}
impl<S: Send, Role> WriteState<S, Role, OnHandle> for &AktorOnTask<S, Role> {
    type Lease = AktorOnTaskState<S>;
}

impl<S: Send, I, O, Role> ReadCall<S, I, O, Role, OnHandle> for &AktorOnTask<S, Role> {
    type Request<F, Fut> = Prepared<S, I, O, Names<'static, (F, Fut)>>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Prepared::new(self, operation, input)
    }
}
impl<S: Send, I, O, Role> WriteCall<S, I, O, Role, OnHandle> for &AktorOnTask<S, Role> {
    type Request<F, Fut> = Prepared<S, I, O, Names<'static, (F, Fut)>>;

    #[inline(always)]
    fn dispatch<F, W, Fut>(
        self,
        operation: AktorOperation,
        _: F,
        input: I,
        _: W,
    ) -> Self::Request<F, Fut>
    where
        F: Body<S, I, O>,
        W: FnOnce(Self::Lease, I) -> Fut,
        Fut: Future<Output = (Self::Lease, O)>,
    {
        Prepared::new(self, operation, input)
    }
}
