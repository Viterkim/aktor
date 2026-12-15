use super::*;
use crate::{operation::AktorOperation, setup::AktorIntervalLogic};

#[cfg(all(feature = "tokio", not(target_family = "wasm")))]
mod tokio {
    use super::*;

    impl AktorMode for TokioTask {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn crate::task::hooks::AktorTaskInterval<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::TokioTask;
        const MAX_CAPACITY: usize = ::tokio::sync::Semaphore::MAX_PERMITS;
    }

    impl AktorMode for TokioThread {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn AktorIntervalLogic<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::TokioThread;
        const MAX_CAPACITY: usize = ::tokio::sync::Semaphore::MAX_PERMITS;
    }

    #[cfg(feature = "local")]
    impl AktorMode for TokioLocal<'_> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;

        const EXECUTION: AktorExecution = AktorExecution::TokioLocal;
    }
}

#[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
mod standard {
    use super::*;

    impl AktorMode for StdThread {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn AktorIntervalLogic<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::StdThread;
        const MAX_CAPACITY: usize = ::tokio::sync::Semaphore::MAX_PERMITS;
    }
}

#[cfg(feature = "bevy")]
mod bevy {
    use super::*;

    impl AktorMode for BevyLocal<'_> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;

        const EXECUTION: AktorExecution = AktorExecution::BevyLocal;
    }

    impl AktorMode for BevyTask<'_> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn crate::task::hooks::AktorTaskInterval<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::BevyTask;
        const MAX_CAPACITY: usize = ::tokio::sync::Semaphore::MAX_PERMITS;
    }
}

#[cfg(feature = "local")]
pub(crate) fn spawner<Form, O: crate::AktorJobOutput<Form, Value = ()>>(
    spawn: impl Fn(LocalFuture<'static, ()>) -> O + 'static,
) -> LocalSpawner {
    Rc::new(move |future| {
        let Err((data, report)) = spawn(future).into_job() else {
            return Ok(());
        };
        let tree = SpawnErr.er_save("spawn", report);

        #[cfg(feature = "std")]
        if let Err(panic) = crate::panic::drop_error(data) {
            return Err(tree.er_add(panic));
        }
        #[cfg(not(feature = "std"))]
        drop(data);

        Err(tree)
    })
}

#[cfg(feature = "local")]
mod local {
    use super::*;

    #[allow(non_snake_case)]
    pub fn Custom<Clock: AktorGroupClock, Runner>(
        _clock: Clock,
        runner: Runner,
    ) -> Custom<Clock, Runner> {
        Custom {
            runner,
            clock: PhantomData,
        }
    }

    #[allow(non_snake_case)]
    pub fn Local<Clock: AktorGroupClock>() -> Local<Clock> {
        Local { clock: PhantomData }
    }

    impl<Clock: AktorGroupClock, Runner> AktorMode for Custom<Clock, Runner> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;

        const EXECUTION: AktorExecution = AktorExecution::Custom;
    }

    impl<Clock: AktorGroupClock> AktorMode for Local<Clock> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;

        const EXECUTION: AktorExecution = AktorExecution::Local;
    }
}

#[cfg(feature = "local")]
pub use local::*;

#[cfg(feature = "embassy")]
mod embassy {
    use super::*;

    impl AktorMode for EmbassyLocal {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;

        const EXECUTION: AktorExecution = AktorExecution::EmbassyLocal;
    }
}

#[cfg(feature = "embassy_cross_core")]
mod cross_core {
    use super::*;

    impl AktorMode for EmbassyCrossCore {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;
        const EXECUTION: AktorExecution = AktorExecution::EmbassyCrossCore;
    }
}

#[cfg(aktor_browser_local)]
mod browser {
    use super::*;

    impl AktorMode for BrowserLocal {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorIntervalLogic<S>;

        const EXECUTION: AktorExecution = AktorExecution::BrowserLocal;
    }
}

#[cfg(all(
    feature = "wasm_browser_workers",
    target_family = "wasm",
    target_os = "unknown"
))]
impl<C: crate::AktorWorkerContract> AktorMode for BrowserWebWorker<C> {
    type Each<T: 'static> = dyn FnMut(&mut T, AktorOperation);
    type Interval<T: 'static> = dyn AktorIntervalLogic<T>;

    const EXECUTION: AktorExecution = AktorExecution::BrowserWebWorker;
}

#[cfg(all(
    feature = "wasm_threads",
    target_family = "wasm",
    target_os = "unknown",
    target_feature = "atomics"
))]
impl AktorMode for BrowserThread {
    type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
    type Interval<S: 'static> = dyn AktorIntervalLogic<S> + Send;

    const EXECUTION: AktorExecution = AktorExecution::BrowserThread;
}
