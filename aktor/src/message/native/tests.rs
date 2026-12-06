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

type TestPacket = Packet<fn(&mut (), ()), (), ()>;

#[tokio::test]
async fn admit_during_shutdown() -> ErTest {
    let (inner, _mailbox) = crate::queue::channel(1).unwrap();
    let handle = crate::listener::Handle::<()>::new(inner);
    let request = call_async(
        &handle,
        crate::operation::Operation {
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

#[test]
fn cancelled_sessions() -> ErTest {
    use crate::latest::{SendLatest, Session};

    let (inner, mailbox) = crate::queue::channel(1).unwrap();
    let handle = crate::listener::Handle::<()>::new(inner);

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

    er_assert_err!(
        mailbox.receiver.try_recv(),
        tokio::sync::mpsc::error::TryRecvError::Empty
    );

    Ok(())
}

#[tokio::test]
async fn latest_publication() -> ErTest {
    use crate::latest::{SendLatest, Session};
    use std::{sync::mpsc, time::Duration};

    let (inner, mut mailbox) = crate::queue::channel(1).unwrap();
    let handle = crate::listener::Handle::<usize>::new(inner);
    let (sender, results) = (&handle).session(
        crate::operation::Operation {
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

    let mut state = 0;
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
    assert_eq!(state, 1000, "shutdown lost the completed latest send");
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
fn wake() -> ErTest {
    let packet = Arc::new(TestPacket::new(operation, (), None));
    let callbacks = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(LockCheckingWake {
        packet: Arc::downgrade(&packet),
        callbacks: Arc::clone(&callbacks),
    }));

    packet.data.lock().completion = Completion::Waiting(Some(waker));

    packet.finish(Ok(()));

    assert_eq!(callbacks.load(Ordering::SeqCst), 2);

    Ok(())
}

#[test]
fn replace() -> ErTest {
    let packet = Arc::new(TestPacket::new(operation, (), None));
    let callbacks = Arc::new(AtomicUsize::new(0));
    let first_waker = Waker::from(Arc::new(LockCheckingWake {
        packet: Arc::downgrade(&packet),
        callbacks: Arc::clone(&callbacks),
    }));

    assert!(
        packet
            .poll(&mut Context::from_waker(&first_waker))
            .is_pending()
    );
    drop(first_waker);

    assert!(
        packet
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );

    assert_eq!(callbacks.load(Ordering::SeqCst), 1);

    packet.finish(Ok(()));

    assert!(matches!(
        packet.poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(()))
    ));

    Ok(())
}

#[test]
fn finish_during_waker_clone() {
    let packet = TestPacket::new(operation, (), None);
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

    let packet = Packet::new(async |_: &mut (), _: BrokenInput| (), BrokenInput, None);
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
