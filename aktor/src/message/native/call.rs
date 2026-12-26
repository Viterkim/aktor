use super::*;
use crate::{
    listener::Handle, message::body::boxed, operation::AktorOperation, queue::HandleInner,
};
use core::ops::AsyncFnOnce;

#[cfg(any(aktor_remote, feature = "testing", test))]
pub fn call_async<S: 'static, Role, F, I, O>(
    handle: &Handle<S, Role>,
    operation: AktorOperation,
    function: F,
    input: I,
) -> AktorRequest<S, O>
where
    F: for<'s> AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    call(handle, operation, function, input)
}

pub fn call<S: 'static, Role, F, I, O>(
    handle: &Handle<S, Role>,
    operation: AktorOperation,
    function: F,
    input: I,
) -> AktorRequest<S, O>
where
    F: Body<S, I, O>,
    I: Send + 'static,
    O: Send + 'static,
{
    let call = Packed::new(input, function.kept());
    request(&handle.inner, operation, boxed::<S, I, O, F>, call)
}

fn request<S, I: Send + 'static, O: Send + 'static>(
    handle: &Arc<HandleInner<Message>>,
    operation: AktorOperation,
    run: Run<I, O>,
    call: I,
) -> AktorRequest<S, O> {
    let packet = Packet::new(run, call);
    #[cfg(aktor_remote)]
    let packet = {
        let mut packet = packet;
        packet.admission = Some(handle.admission.clone());
        packet
    };

    let packet = Arc::new(packet);
    AktorRequest {
        state: PhantomData,
        submission: Submission::Unsent {
            sender: handle.clone(),
            message: Message {
                operation,
                job: packet.clone(),
                finished: false,
                reply: true,
            },
        },
        reply: AktorReply {
            admission: handle.admission.clone(),
            answer: Some(packet),
            status: ReplyStatus::Waiting,
            dead: crate::turn::DeadCall::new(operation),
        },
    }
}

pub fn detached<S: 'static, F>(operation: AktorOperation, function: F) -> Message
where
    F: for<'s> AsyncFnOnce(&'s mut S, ()) + Send + 'static,
{
    let call = Packed::new((), function.kept());

    Message {
        operation,
        job: Arc::new(Packet::new(boxed::<S, (), (), F>, call)),
        finished: false,
        reply: false,
    }
}
