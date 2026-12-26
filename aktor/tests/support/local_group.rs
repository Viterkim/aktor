extern crate alloc;
use aktor::{
    AktorClosed, AktorJobOutput, AktorLocalMainSetup, AktorMain, AktorStartError,
    local::{AktorGroup, AktorMainStarting, clock::AktorGroupClock},
    message::LocalFuture,
};
use alloc::{boxed::Box, rc::Rc, string::String};
use core::{
    cell::RefCell,
    task::{Context, Waker},
    time::Duration,
};

type Opened<C, Started, Form> = Result<
    AktorMain<<Started as AktorJobOutput<Form>>::Value, AktorGroup<C>>,
    (
        AktorStartError<<Started as AktorJobOutput<Form>>::Err>,
        String,
    ),
>;
type Driver = LocalFuture<'static, Option<AktorClosed>>;

pub fn launch<C, S, Started, Form, F, O, M>(
    clock: C,
    start: S,
    grace: Duration,
    on_close: F,
    failure_ids: core::num::NonZeroU128,
) -> (
    impl Future<Output = Opened<C, Started, Form>> + Unpin,
    Driver,
)
where
    C: AktorGroupClock,
    S: AsyncFnOnce(&AktorMainStarting<C>) -> Started,
    Started: AktorJobOutput<Form>,
    F: FnOnce(AktorClosed) -> O + 'static,
    O: aktor::AktorCloseOutput<M>,
    O::Future: 'static,
{
    let scheduled = Rc::new(RefCell::new(None));
    let executor = scheduled.clone();
    let snapshot = Rc::new(core::cell::OnceCell::new());
    let observed = snapshot.clone();

    let mut opening = Box::pin(aktor::aktor_main(AktorLocalMainSetup {
        on_failure: |(_, report)| std::eprintln!("{report}"),
        failure_ids,
        clock,
        spawn: move |future| {
            *executor.borrow_mut() = Some(future);
        },
        start,
        on_close: move |closed| {
            observed.set(closed.clone()).unwrap();
            on_close(closed)
        },
        grace,
    }));

    // The driver only exists after the first poll.
    let mut cx = Context::from_waker(Waker::noop());
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    let driver = scheduled.borrow_mut().take().unwrap();

    (
        opening,
        Box::pin(async move {
            driver.await;
            snapshot.get().cloned()
        }),
    )
}
