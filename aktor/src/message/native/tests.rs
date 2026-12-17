use super::*;
use crate::{operation::hooks::CallHooks, serve::Mail};
use core::task::{Context, Poll};
use er::*;
use std::{
    sync::{
        Weak,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Wake, Waker},
};

type TestPacket = Packet<(), fn(&mut (), ()), (), ()>;

#[tokio::test]
async fn admit_during_shutdown() -> ErTest {
    let (inner, _mailbox) = crate::queue::channel(1).unwrap();
    let handle = crate::listener::Handle::<()>::new(inner);
    let request = call_async(
        &handle,
        crate::operation::AktorOperation {
            name: "test",
            caller: std::panic::Location::caller(),
        },
        async |_, ()| (),
        (),
    );
    handle.inner.admission.shutdown();

    assert!(matches!(
        core::pin::pin!(request.send())
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Pending
    ));

    Ok(())
}

use crate::queue::latest::SERVICE_GATE;

#[tokio::test]
async fn latest_without_results() -> ErTest {
    use crate::latest::{SendLatest, Session};

    let (inner, mailbox) = crate::queue::channel(1).unwrap();
    let handle = crate::listener::Handle::<usize>::new(inner);
    let (sender, results) = (&handle).session(
        crate::operation::AktorOperation {
            name: "update",
            caller: core::panic::Location::caller(),
        },
        async |state, input| {
            tokio::task::yield_now().await;
            *state = input;
        },
    );

    sender.send(1);
    let mut state: Box<dyn Any> = Box::new(0_usize);
    let mut hooks = CallHooks::NONE;
    let mut first = mailbox.receiver.try_recv()?;

    tokio::join!(
        biased;
        first.run(&mut state, &mut hooks),
        async move {
            sender.send(2);
            drop(results);
            sender.send(3);
        }
    );

    mailbox
        .receiver
        .try_recv()?
        .run(&mut state, &mut hooks)
        .await;
    assert_eq!(state.downcast_ref::<usize>(), Some(&3));

    Ok(())
}

#[tokio::test]
async fn latest_publication() -> ErTest {
    use crate::latest::{SendLatest, Session};
    use std::{sync::mpsc, time::Duration};

    let (inner, mut mailbox) = crate::queue::channel(1).unwrap();
    let handle = crate::listener::Handle::<usize>::new(inner);
    let (sender, results) = (&handle).session(
        crate::operation::AktorOperation {
            name: "publication",
            caller: std::panic::Location::caller(),
        },
        async |state, input| {
            *state = input;
            input
        },
    );

    let first = sender.clone();
    let (entered, entering) = mpsc::channel();
    let (resume, resuming) = mpsc::channel();
    let sending = std::thread::spawn(move || {
        SERVICE_GATE.with(|gate| {
            *gate.borrow_mut() = Some(Box::new(move || {
                entered.send(()).unwrap();
                resuming.recv_timeout(Duration::from_secs(5)).unwrap();
            }));
        });

        first.send(1);
    });

    let entered = entering.recv_timeout(Duration::from_secs(5)).is_ok();

    if entered {
        for value in 2..=1000 {
            sender.send(value);
        }
        mailbox.admission.shutdown();
        mailbox.receiver.close();
    }

    let mut state: Box<dyn Any> = Box::new(0_usize);
    let mut hooks = CallHooks::NONE;

    if entered {
        mailbox
            .receiver
            .recv()
            .await
            .er_test()?
            .run(&mut state, &mut hooks)
            .await;
    }

    drop(mailbox);

    resume.send(()).er_test()?;

    sending.join().unwrap();

    assert!(entered, "first sender never reached publication");
    assert_eq!(
        state.downcast_ref::<usize>(),
        Some(&1000),
        "shutdown lost the completed latest send"
    );
    drop(results);

    Ok(())
}

struct LockCheckingWake {
    packet: Weak<TestPacket>,
    callbacks: Arc<AtomicUsize>,
}
impl LockCheckingWake {
    fn check(&self) {
        let packet = self.packet.upgrade().expect("packet still exists");
        assert!(packet.data.try_lock().is_some());
        self.callbacks.fetch_add(1, Ordering::SeqCst);
    }
}
impl Wake for LockCheckingWake {
    fn wake(self: Arc<Self>) {
        self.check();
    }
}
impl Drop for LockCheckingWake {
    fn drop(&mut self) {
        self.check();
    }
}

fn operation(_: &mut (), _: ()) {}

#[test]
fn replace() {
    let packet = Arc::new(TestPacket::new(operation, ()));
    let register = |callbacks| {
        let waker = Waker::from(Arc::new(LockCheckingWake {
            packet: Arc::downgrade(&packet),
            callbacks,
        }));

        assert!(packet.poll(&mut Context::from_waker(&waker)).is_pending());
    };

    let first = Arc::new(AtomicUsize::new(0));
    let replacement = Arc::new(AtomicUsize::new(0));
    register(first.clone());
    register(replacement.clone());
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(replacement.load(Ordering::SeqCst), 0);

    packet.finish(Ok(()));
    assert_eq!(replacement.load(Ordering::SeqCst), 2);
}

#[test]
fn finish_during_waker_clone() {
    let packet = TestPacket::new(operation, ());
    let result = packet.poll_with(Waker::noop(), |waker| {
        assert!(packet.data.try_lock().is_some());
        packet.finish(Ok(()));
        waker.clone()
    });
    assert!(matches!(result, Poll::Ready(Ok(()))));
}

#[test]
fn close_after_wake_panics() {
    struct BrokenInput;
    impl Drop for BrokenInput {
        fn drop(&mut self) {
            panic!("input failed");
        }
    }

    struct BrokenWake;
    impl Wake for BrokenWake {
        fn wake(self: Arc<Self>) {
            panic!("wake failed");
        }
    }

    let packet = Packet::<(), _, _, ()>::new(async |_: &mut (), _: BrokenInput| (), BrokenInput);
    let waker = Waker::from(Arc::new(BrokenWake));
    assert!(packet.poll(&mut Context::from_waker(&waker)).is_pending());

    let error =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| packet.close(true))).unwrap_err();
    let report = crate::panic::panic_tree(&error).er_report();
    assert!(
        report.contains("wake failed") && report.contains("input failed"),
        "{report}"
    );
}
