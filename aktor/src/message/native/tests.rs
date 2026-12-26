use super::*;
use crate::{operation::hooks::CallHooks, queue::latest::SERVICE_GATE, serve::Mail};
use core::task::Poll;
use er::*;
use std::{
    sync::{
        Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Wake, Waker},
};

type TestPacket = Packet<Packed<(), ()>, ()>;

#[tokio::test]
async fn latest_without_results() -> ErTest {
    use crate::latest::{SendLatest, Session};

    let (inner, mailbox) = crate::queue::channel(1);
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

    let (inner, mut mailbox) = crate::queue::channel(1);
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
        assert!(packet.completion.0.try_lock().is_some());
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

fn packet() -> TestPacket {
    Packet::new(|_, _, _| Box::pin(async {}), Packed::new((), ()))
}

#[test]
fn replace() {
    let packet = Arc::new(packet());
    let register = |callbacks| {
        let waker = Waker::from(Arc::new(LockCheckingWake {
            packet: Arc::downgrade(&packet),
            callbacks,
        }));

        assert!(packet.completion.poll(&waker).is_pending());
    };

    let replacement = Arc::new(AtomicUsize::new(0));
    register(Arc::default());
    register(replacement.clone());

    packet.completion.finish(Ok(()));
    assert_eq!(replacement.load(Ordering::SeqCst), 2);
}

#[test]
fn finish_during_waker_clone() {
    let packet = packet();
    let result = packet.completion.poll_with(Waker::noop(), |waker| {
        assert!(packet.completion.0.try_lock().is_some());
        packet.completion.finish(Ok(()));
        waker.clone()
    });
    assert!(matches!(result, Poll::Ready(Ok(()))));
}

#[test]
fn close_after_wake_panics() {
    struct Broken(&'static str);
    impl Drop for Broken {
        fn drop(&mut self) {
            panic!("{} failed", self.0);
        }
    }

    struct BrokenWake(AtomicBool);
    impl Wake for BrokenWake {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
            panic!("wake failed");
        }
    }

    let call = Packed::new(Broken("input"), Broken("capture"));
    let packet = Packet::<_, ()>::new(|_, _, _| Box::pin(async {}), call);
    let wake = Arc::new(BrokenWake(AtomicBool::new(false)));
    let waker = Waker::from(wake.clone());
    assert!(packet.completion.poll(&waker).is_pending());

    let error = crate::panic::catch(|| packet.close(true)).unwrap_err();
    assert!(wake.0.load(Ordering::SeqCst));

    let report = crate::panic::lines(&crate::panic::panics_in(&error));
    for text in ["input failed", "capture failed"] {
        assert!(report.contains(text), "{report}");
    }
}
