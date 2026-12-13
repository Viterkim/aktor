use super::*;
use er::*;

#[test]
fn queued_input() -> ErTest {
    let (handle, mut owner) = crate::local::channel::<u32, ()>(1).unwrap();
    let (sender, results) = (&handle).session(AktorOperation::INTERVAL, async |state, input| {
        *state = input;
    });

    sender.send(1);
    drop(results);
    sender.send(2);
    drop(sender);

    let mut message = handle.inner.services.borrow_mut().pop_front().er_test()?;
    let mut state = 0;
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
