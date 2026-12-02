use super::*;
use alloc::vec::Vec;
use er::*;

#[test]
fn cancelled() -> ErTest {
    let (handle, _owner) = crate::local::channel::<(), (), ()>(1).unwrap();

    let mut sessions = Vec::new();
    for _ in 0..1000 {
        let (sender, results) = (&handle).session(
            crate::operation::Operation {
                name: "cancelled",
                caller: core::panic::Location::caller(),
            },
            async |_, input: u32| input,
        );
        sender.send(9);
        sessions.push((sender, results));
    }
    while let Some(session) = sessions.pop() {
        drop(session);
    }

    assert!(handle.inner.services.borrow().is_empty());

    Ok(())
}
