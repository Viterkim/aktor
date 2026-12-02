extern crate alloc;
use aktor::{
    AktorKind, AktorSetup, AktorShutdownReport, AktorStarted,
    local::{AktorGroup, clock::AktorGroupClock},
    message::LocalFuture,
};
use alloc::{boxed::Box, rc::Rc, string::String};
use core::{cell::RefCell, time::Duration};

type Opening<C, A> = Result<
    (
        AktorStarted<((), <A as aktor::setup::Member>::Handles), AktorGroup<C>>,
        ((), <A as aktor::setup::Member>::Opened),
    ),
    (
        aktor::AktorStartError<
            aktor::AktorBranch<core::convert::Infallible, <A as aktor::setup::Member>::Error>,
        >,
        String,
    ),
>;

pub fn launch<C, A, F, O, M, Path>(
    actors: A,
    grace: Duration,
    on_close: F,
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> (
    impl Future<Output = Opening<C, A>>,
    LocalFuture<'static, Option<AktorShutdownReport>>,
)
where
    C: AktorGroupClock,
    A: aktor::AktorActors<Path, Group = AktorGroup<C>>,
    F: FnOnce(AktorShutdownReport) -> O + 'static,
    O: aktor::AktorShutdownOutput<M>,
    O::Future: 'static,
{
    let scheduled = Rc::new(RefCell::new(None));
    let executor = scheduled.clone();
    let kind = AktorKind::Local::<C, _, _>(move |future| {
        *executor.borrow_mut() = Some(future);
        Ok::<(), ((), String)>(())
    });
    let snapshot = Rc::new(core::cell::OnceCell::new());
    let observed = snapshot.clone();
    let opening = aktor::aktor_start(AktorSetup {
        actors: (kind, actors),
        on_close: move |report: AktorShutdownReport| {
            observed.set(report.clone()).unwrap();
            on_close(report)
        },
        grace,
        #[cfg(target_family = "wasm")]
        producer,
    });
    let driver = scheduled.borrow_mut().take().unwrap();
    (
        opening,
        Box::pin(async move {
            driver.await;
            snapshot.get().cloned()
        }),
    )
}
