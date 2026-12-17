use super::*;
use crate::latest::{SendLatest, Session};
use crate::message::AktorLatestSender;
use crate::operation::hooks::CallHooks;
use crate::queue;
use crate::serve::Mail;
use er::*;
use std::{
    future::Future,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Wake, Waker},
};

#[test]
fn capacity() -> ErTest {
    let max = tokio::sync::Semaphore::MAX_PERMITS;

    assert!(matches!(
        queue::channel::<()>(max + 1),
        Err(crate::message::AktorStateError::CapacityTooLarge)
    ));

    for capacity in [1, max] {
        assert!(queue::channel::<()>(capacity).is_ok());
    }

    Ok(())
}

struct LatestWake {
    sender: AktorLatestSender<usize>,
    entered: AtomicBool,
}
impl Wake for LatestWake {
    fn wake(self: Arc<Self>) {
        if !self.entered.swap(true, Ordering::SeqCst) {
            self.sender.send(2);
        }
    }
}

#[tokio::test]
async fn latest_wake() -> ErTest {
    let (inner, mut mailbox) = queue::channel(1).unwrap();
    let handle = Handle::<usize>::new(inner);
    let (sender, mut output) = (&handle).session(
        crate::operation::AktorOperation {
            name: "callback",
            caller: std::panic::Location::caller(),
        },
        async |state, input: usize| {
            *state = input;
            input
        },
    );

    let wake = Arc::new(LatestWake {
        sender: sender.clone(),
        entered: AtomicBool::new(false),
    });
    let waker = Waker::from(wake.clone());
    let mut receiver = Box::pin(mailbox.receiver.recv());

    assert!(
        receiver
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );

    sender.send(1);
    drop(receiver);

    let mut state: Box<dyn core::any::Any> = Box::new(0_usize);
    let mut hooks = CallHooks::NONE;

    mailbox
        .receiver
        .try_recv()
        .er_test()?
        .run(&mut state, &mut hooks)
        .await;
    assert_eq!(output.next().await, Some(2));
    er_assert_err!(
        mailbox.receiver.try_recv(),
        tokio::sync::mpsc::error::TryRecvError::Empty
    );

    Ok(())
}

#[test]
fn secondary_panic_payload() -> ErTest {
    struct BrokenDrop;
    impl Drop for BrokenDrop {
        fn drop(&mut self) {
            panic!("secondary payload destructor");
        }
    }

    crate::panic::dispose_secondary(Box::new(BrokenDrop));

    Ok(())
}
