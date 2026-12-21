extern crate alloc;
use aktor::{
    AktorJobOutput, AktorLocalMainSetup, AktorMain, AktorShutdownReport, AktorStartError,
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
type Driver = LocalFuture<'static, Option<AktorShutdownReport>>;

pub fn launch<C, S, Started, Form, F, O, M>(
    clock: C,
    start: S,
    grace: Duration,
    on_close: F,
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> (
    impl Future<Output = Opened<C, Started, Form>> + Unpin,
    Driver,
)
where
    C: AktorGroupClock,
    S: AsyncFnOnce(&AktorMainStarting<C>) -> Started,
    Started: AktorJobOutput<Form>,
    F: FnOnce(AktorShutdownReport) -> O + 'static,
    O: aktor::AktorShutdownOutput<M>,
    O::Future: 'static,
{
    let scheduled = Rc::new(RefCell::new(None));
    let executor = scheduled.clone();
    let snapshot = Rc::new(core::cell::OnceCell::new());
    let observed = snapshot.clone();

    let mut opening = Box::pin(aktor::aktor_main(AktorLocalMainSetup {
        #[cfg(target_family = "wasm")]
        producer,
        clock,
        spawn: move |future| {
            *executor.borrow_mut() = Some(future);
        },
        start,
        on_close: move |report: AktorShutdownReport| {
            observed.set(report.clone()).unwrap();
            on_close(report)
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
