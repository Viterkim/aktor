use super::*;
use crate::{AktorExecution, AktorStuck, latest::Session, local};
use core::{
    cell::RefCell,
    num::NonZeroU128,
    ops::AsyncFnOnce,
    task::{Context, Poll, Waker},
};
use std::{
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Wake,
};

#[test]
fn lost_session() -> ErTest {
    let (handle, inbox) = channel::<()>(1, None);
    let (sender, mut results) = (&handle).session(AktorOperation::INTERVAL, async |_, ()| {});
    let mut cx = Context::from_waker(Waker::noop());

    sender.send(());
    drop(inbox.poll(None::<()>));
    assert!(core::pin::pin!(results.next()).poll(&mut cx).is_pending());

    sender.send(());
    assert!(inbox.poll(None::<()>).is_pending());

    Ok(())
}

std::thread_local! {
    pub static EMPTY_QUEUE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
}

fn ready<F: Future>(future: F) -> F::Output {
    let mut future = core::pin::pin!(future);

    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("available work did not finish"),
    }
}

#[test]
fn panic_cleanup() -> ErTest {
    for setup in [false, true] {
        let mut group = crate::embassy::AktorGroup::with_grace(
            core::time::Duration::from_secs(1),
            |_| {},
            NonZeroU128::MIN,
        );
        let driver = group.listen().er_test()?;
        let name = "panicking actor";
        let (handle, owner) = local::cross_core_channel::<u32>(1, &group, name);

        let request = AktorCrossCoreRequest::new(
            &handle,
            AktorOperation {
                name: "panic",
                caller: core::panic::Location::caller(),
            },
            async |state: &mut u32, ()| {
                *state = 7;
                panic!("operation failed");
            },
            (),
        );

        drop(request.push());

        let cleaned = Rc::new(RefCell::new(Vec::new()));
        let observed = cleaned.clone();
        let steps = local::Steps::new(
            async move || {
                if setup {
                    panic!("initialization failed");
                }

                Ok::<_, ((), String)>(0_u32)
            },
            async move |state: u32| {
                local::event::yield_now().await;

                observed.borrow_mut().push(state);
            },
            local::every_call(),
        );
        let actor = (
            name.into(),
            AktorExecution::EmbassyCrossCore,
            AktorStuck::Cancel,
        );
        let (_id, _ready) = group.spawn_owner(actor, owner, CallHooks::NONE, steps)?;
        let report = drive(driver);

        let reason = if setup {
            "initialization failed"
        } else {
            "operation failed"
        };

        assert_eq!(&**cleaned.borrow(), if setup { &[][..] } else { &[7][..] });
        assert!(report.failures[0].report().contains(reason));
    }

    Ok(())
}

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn drive<F: Future>(future: F) -> F::Output {
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    let mut future = core::pin::pin!(future);

    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }

        assert_ne!(wakes.0.swap(0, Ordering::Relaxed), 0, "owner stalled");
    }
}

fn run(inbox: Inbox, end: impl AsyncFnOnce(u32) + 'static) {
    let owner = local::channel_with_inbox(NonZeroU128::MIN, inbox);
    let steps = local::Steps::new(
        async || Ok::<_, ((), String)>(0_u32),
        end,
        local::every_call(),
    );

    drive(owner.running(steps).run(Box::new(|result| {
        if let Err((_, report)) = result {
            panic!("{report}");
        }

        Ok(())
    })));
}

#[test]
fn close_drain() -> ErTest {
    for explicit in [true, false] {
        let (handle, inbox) = channel::<u32>(1, None);
        let completion = handle.completion();
        let (send, empty) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            empty.recv().unwrap();
            let request = AktorCrossCoreRequest::new(
                &handle,
                AktorOperation {
                    name: "increment",
                    caller: core::panic::Location::caller(),
                },
                async |state: &mut u32, ()| {
                    *state += 1;
                },
                (),
            );

            drop(request.push());

            if explicit {
                drop(handle.shutdown());
            }
        });

        EMPTY_QUEUE.with(|action| {
            *action.borrow_mut() = Some(Box::new(move || {
                send.send(()).unwrap();
                producer.join().unwrap();
            }));
        });

        let cleaned = Rc::new(RefCell::new(None));
        let observed = cleaned.clone();
        run(inbox, async move |state| {
            *observed.borrow_mut() = Some(state);
        });

        ready(core::future::IntoFuture::into_future(completion)).er_test()?;
        assert_eq!(*cleaned.borrow(), Some(1), "accepted work was discarded");
    }

    Ok(())
}

#[test]
fn weak_upgrade() -> ErTest {
    let (handle, inbox) = channel::<u32>(1, None);
    let weak = handle.downgrade();
    let survivor = weak.upgrade().er_test()?;
    let completion = handle.completion();

    drop(handle);

    let mut reply = AktorCrossCoreRequest::new(
        &survivor,
        AktorOperation {
            name: "increment",
            caller: core::panic::Location::caller(),
        },
        async |state: &mut u32, ()| {
            *state += 1;
            *state
        },
        (),
    )
    .push();

    drop(survivor);

    run(inbox, async |_| {});
    ready(core::future::IntoFuture::into_future(completion)).er_test()?;
    assert_eq!(reply.try_take(), Some(1));

    let (handle, _inbox) = channel::<u32>(1, None);
    let weak = handle.downgrade();
    drop(handle);

    assert!(weak.upgrade().is_none());

    Ok(())
}
