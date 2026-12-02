use super::*;
use crate::listener::Handle;

/// Queue a closure on a listener handle. The Unix server uses this after decoding an operation.
pub fn call_async<S: 'static, Role, F, I, O>(
    handle: &Handle<S, Role>,
    operation: crate::operation::Operation,
    function: F,
    input: I,
) -> Request<S, O>
where
    F: for<'s> core::ops::AsyncFnOnce(&'s mut S, I) -> O + Send + 'static,
    I: Send + 'static,
    O: Send + 'static,
{
    let packet = Arc::new(Packet::new(
        function,
        input,
        Some(handle.inner.admission.clone()),
    ));

    Request {
        state: RequestState::Fresh {
            sender: handle.inner.clone(),
            operation,
            packet,
        },
        reply: Reply {
            admission: handle.inner.admission.clone(),
            answer: None,
            status: crate::turn::ReplyStatus::Waiting,
            dead: Default::default(),
        },
    }
}

/// A message nobody waits on, like an interval's turn.
#[cfg(not(target_family = "wasm"))]
pub(crate) fn detached<S: 'static, F>(
    operation: crate::operation::Operation,
    function: F,
) -> Message<S>
where
    F: for<'s> core::ops::AsyncFnOnce(&'s mut S, ()) + Send + 'static,
{
    Message {
        operation,
        job: Arc::new(Packet::new(function, (), None)),
        finished: false,
        reply: false,
    }
}
