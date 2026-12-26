use super::super::*;
use crate::{
    call::{PushRequest, Request, Start, Unsent},
    message::consumed,
};
use core::{
    pin::Pin,
    task::{Context, Poll},
};

impl<S, I, O: 'static, Role> AktorWebWorkerRequest<S, I, O, Role> {
    fn send(&mut self, place: Place) {
        let (inner, input) = self.pending.take().unwrap_or_else(|| consumed());
        if inner.closed.get() {
            inner.group.late_call(&inner.name, self.operation);
            return;
        }

        let encode = self.encoder;
        let input = match codec(move || encode(&input)) {
            Ok(sent) => Payload::from(sent),
            Err(error) => {
                let mut error = WireFailure::from_tree(error);
                error.failure_id = Some(inner.record_at(self.operation.phase(), &error));
                inner.remember_failure(error);
                return;
            }
        };

        // The user's encoder can close the worker.
        if inner.closed.get() {
            return;
        }

        let (answer, response) = oneshot::channel();
        let decoder = self.decoder;
        let answer: Answer = Box::new(move |output, record| {
            if answer.is_closed() {
                return output.err().map(record);
            }

            match output.and_then(|bytes| decoder(&bytes)) {
                Ok(value) => {
                    drop(answer.send(value));
                    None
                }
                Err(error) => Some(record(error)),
            }
        });

        let id = inner.next_id();
        self.reply.response = Some((id, response));
        inner.enqueue(
            id,
            self.operation,
            Job::Call {
                input: Some(input),
                answer: Some(answer),
                place,
            },
        );
    }

    pub fn push(mut self) -> AktorWebWorkerReply<O> {
        self.send(Place::Pushed);
        self.reply
    }
}
impl<S, I, O, Role> Unpin for AktorWebWorkerRequest<S, I, O, Role> {}
impl<S, I, O: 'static, Role> PushRequest for AktorWebWorkerRequest<S, I, O, Role> {
    type Reply = AktorWebWorkerReply<O>;

    fn push(self) -> Self::Reply {
        self.push()
    }
}
impl<S, I, O: 'static, Role> Request for AktorWebWorkerRequest<S, I, O, Role> {
    type Call<T, Input> = Unsent<T, Input, Self>;
    type Sent = Self;
    type Body = ();
}
impl<S, I, O: 'static, Role> Start for AktorWebWorkerRequest<S, I, O, Role> {
    fn start(self) -> Self {
        self
    }
}
impl<S, I, O: 'static, Role> Future for AktorWebWorkerRequest<S, I, O, Role> {
    type Output = O;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if this.pending.is_some() {
            let closed = this
                .reply
                .runner
                .as_ref()
                .is_some_and(|(group, _)| this.reply.dead.runner_closed(cx, group));
            if !closed {
                this.send(Place::Awaited);
            }
        }

        Pin::new(&mut this.reply).poll(cx)
    }
}

shows! {
    [S, I, O, Role] AktorWebWorkerRequest<S, I, O, Role> (request => call: request.operation.name);
}
