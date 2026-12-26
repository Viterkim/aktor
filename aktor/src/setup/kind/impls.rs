use super::*;
use crate::operation::AktorOperation;
#[cfg(aktor_browser_workers)]
use crate::setup::AktorIntervalLogic;
#[cfg(feature = "local")]
use crate::setup::intervals::AktorLocalInterval;
#[cfg(aktor_threads)]
use crate::setup::thread::AktorThreadInterval;

#[cfg(aktor_tokio)]
mod tokio {
    use super::*;

    impl AktorMode for TokioTask {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn crate::task::hooks::AktorTaskInterval<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::TokioTask;
    }

    impl AktorMode for TokioThread {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn AktorThreadInterval<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::TokioThread;
    }

    #[cfg(feature = "local")]
    impl AktorMode for TokioLocal<'_> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::TokioLocal;
    }
}

#[cfg(aktor_std_thread)]
mod standard {
    use super::*;

    impl AktorMode for StdThread {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn AktorThreadInterval<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::StdThread;
    }
}

#[cfg(feature = "bevy")]
mod bevy {
    use super::*;

    impl AktorMode for BevyLocal<'_> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::BevyLocal;
    }

    impl AktorMode for BevyTask<'_> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
        type Interval<S: 'static> = dyn crate::task::hooks::AktorTaskInterval<S> + Send;

        const EXECUTION: AktorExecution = AktorExecution::BevyTask;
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
        let tree = SpawnErr.er_save("what your `spawn` returned", report);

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

    impl<Serve> AktorMode for Custom<Serve> {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::Custom;
    }

    impl AktorMode for Local {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::Local;
    }
}

#[cfg(feature = "embassy")]
mod embassy {
    use super::*;

    impl AktorMode for EmbassyLocal {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::EmbassyLocal;
    }

    #[cfg(feature = "embassy_cross_core")]
    impl AktorMode for EmbassyCrossCore {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::EmbassyCrossCore;
    }
}

#[cfg(aktor_browser_local)]
mod browser {
    use super::*;

    impl AktorMode for BrowserLocal {
        type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation);
        type Interval<S: 'static> = dyn AktorLocalInterval<S>;

        const EXECUTION: AktorExecution = AktorExecution::BrowserLocal;
    }
}

#[cfg(aktor_browser_workers)]
impl AktorMode for BrowserWebWorker {
    type Each<T: 'static> = dyn FnMut(&mut T, AktorOperation);
    type Interval<T: 'static> = dyn AktorIntervalLogic<T>;

    const EXECUTION: AktorExecution = AktorExecution::BrowserWebWorker;
}

#[cfg(aktor_browser_threads)]
impl AktorMode for BrowserThread {
    type Each<S: 'static> = dyn FnMut(&mut S, AktorOperation) + Send;
    type Interval<S: 'static> = dyn AktorThreadInterval<S> + Send;

    const EXECUTION: AktorExecution = AktorExecution::BrowserThread;
}

#[cfg(feature = "local")]
shows! {
    [Serve] Custom<Serve> (kind => stuck: kind.stuck);
}
