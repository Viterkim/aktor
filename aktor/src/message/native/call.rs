use super::*;
use crate::listener::Handle;

pub fn call_async<S: 'static, Role, F, I, O>(
    handle: &Handle<S, Role>,
    operation: crate::operation::AktorOperation,
    function: F,
    input: I,
) -> AktorRequest<S, O>
where
    F: for<'s> core::ops::AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    let packet = Packet::<S, F, I, O>::new(function, input);
    #[cfg(all(feature = "remote", unix, not(target_family = "wasm")))]
    let packet = {
        let mut packet = packet;
        packet.admission = Some(handle.inner.admission.clone());
        packet
    };

    let packet = Arc::new(packet);
    AktorRequest {
        state: PhantomData,
        submission: Submission::Unsent {
            sender: handle.inner.clone(),
            message: Message {
                operation,
                job: packet.clone(),
                finished: false,
                reply: true,
            },
        },
        reply: AktorReply {
            admission: handle.inner.admission.clone(),
            answer: Some(packet),
            status: crate::turn::ReplyStatus::Waiting,
            dead: crate::turn::DeadCall::new(operation),
        },
    }
}

pub(crate) fn detached<S: 'static, F>(
    operation: crate::operation::AktorOperation,
    function: F,
) -> Message
where
    F: for<'s> core::ops::AsyncFnOnce(&'s mut S, ()) + Send + 'static,
{
    Message {
        operation,
        job: Arc::new(Packet::<S, F, (), ()>::new(function, ())),
        finished: false,
        reply: false,
    }
}
