use super::*;
use crate::latest::SendLatest;
use core::task::Waker;
use er::*;

#[test]
fn queued_input() -> ErTest {
    let (handle, mut owner) = crate::local::channel(1, core::num::NonZeroU128::MIN);
    let handle = handle.typed::<u32, ()>();
    let (sender, results) = (&handle).session(AktorOperation::INTERVAL, async |state, input| {
        *state = input;
    });

    sender.send(1);
    drop(results);
    sender.send(2);
    drop(sender);

    let message = handle.inner.queue.borrow_mut().pop_front().er_test()?;
    let mut state = 0_u32;
    let mut call = message
        .job
        .run(&mut state, &mut owner.hooks, message.operation);
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(()) = call.as_mut().poll(&mut cx) else {
        panic!("queued update stalled");
    };

    drop(call);
    assert_eq!(state, 2);

    Ok(())
}
