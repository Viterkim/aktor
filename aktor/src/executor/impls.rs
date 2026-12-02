use super::*;
use core::{
    future::Future,
    task::{Context, Poll, Waker},
};
use er::*;
#[cfg(test)]
use std::io;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Wake,
    thread,
};

#[derive(Er)]
pub enum DriverError {
    Runtime,
    Disabled,
}

impl Driver {
    #[cfg(aktor_dedicated)]
    pub fn new(backend: crate::owner::ThreadBackend) -> ErResult<Self, DriverError> {
        match backend {
            #[cfg(feature = "std_thread")]
            crate::owner::ThreadBackend::Std => Ok(Self::Std),
            #[cfg(feature = "tokio")]
            crate::owner::ThreadBackend::Tokio => {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .er(DriverError::runtime)?;
                Ok(Self::Tokio(runtime))
            }
        }
    }

    #[cfg(not(target_family = "wasm"))]
    pub fn clock(&self) -> crate::serve::Clock {
        match self {
            #[cfg(feature = "tokio")]
            Self::Tokio(_) => crate::serve::Clock::Tokio,
            #[cfg(feature = "std_thread")]
            Self::Std => crate::serve::Clock::Std,
        }
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        match self {
            #[cfg(feature = "tokio")]
            Self::Tokio(runtime) => runtime.block_on(future),
            #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
            Self::Std => block_on(future),
        }
    }
}

#[cfg(not(target_family = "wasm"))]
#[derive(Er)]
pub(crate) struct SpawnErr {
    name: &'static str,
}
impl Spawner {
    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn spawn_named(
        &self,
        name: &'static str,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> ErResult<(), SpawnErr> {
        #[cfg(not(any(test, feature = "std_thread")))]
        let _ = name;

        #[cfg(test)]
        let failure = check_spawn(name).er(name)?;

        match self {
            #[cfg(feature = "tokio")]
            Self::Tokio(runtime) => {
                #[cfg(not(test))]
                runtime.spawn(future);
                #[cfg(test)]
                runtime.spawn(async move {
                    FAIL_SPAWN.with(|setting| setting.set(failure));
                    future.await;
                });

                Ok(())
            }
            #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
            Self::Std => {
                // Futures share the thread, each one keeps its own injected failure.
                #[cfg(test)]
                let future = {
                    let mut future = Box::pin(future);

                    core::future::poll_fn(move |cx| {
                        let previous = FAIL_SPAWN.with(|setting| setting.replace(failure));
                        let polled = future.as_mut().poll(cx);

                        FAIL_SPAWN.with(|setting| setting.set(previous));
                        polled
                    })
                };

                super::shared::spawn(Box::pin(future)).er(name)
            }
        }
    }

    pub async fn join<S: Send + 'static>(
        &self,
        thread: crate::listener::Dedicated<S>,
    ) -> Result<S, crate::listener::DedicatedJoinError> {
        match self {
            #[cfg(feature = "tokio")]
            Self::Tokio(_) => thread.join_async().await,
            #[cfg(all(feature = "std_thread", not(target_family = "wasm")))]
            Self::Std => {
                let mut thread = thread;
                thread.wait().await;
                let (done, joined) = tokio::sync::oneshot::channel();

                // The owner signalled before its thread local destructors ran.
                std::thread::Builder::new()
                    .name("aktor thread reaper".into())
                    .spawn(move || drop(done.send(thread.join())))
                    .map_err(crate::listener::DedicatedJoinError::Reaper)?;

                joined
                    .await
                    .map_err(crate::listener::DedicatedJoinError::ReaperGone)?
            }
        }
    }
}

#[cfg(test)]
pub fn check_spawn(name: &str) -> io::Result<Option<&'static str>> {
    let failure = FAIL_SPAWN.with(|failure| failure.get());

    if failure == Some(name)
        && FAIL_SPAWN_AFTER.with(|remaining| {
            let count = remaining.get();
            remaining.set(count.saturating_sub(1));
            count == 0
        })
    {
        return Err(io::Error::other("injected scheduling failure"));
    }

    Ok(failure)
}

#[cfg(test)]
thread_local! {
    pub static FAIL_SPAWN: core::cell::Cell<Option<&'static str>> = const { core::cell::Cell::new(None) };
    pub static FAIL_SPAWN_AFTER: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

struct ThreadWake {
    thread: thread::Thread,
    notified: AtomicBool,
}
impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.notified.swap(true, Ordering::Release) {
            self.thread.unpark();
        }
    }
}

pub fn block_on<F: Future>(future: F) -> F::Output {
    // The park token belongs to the whole thread. The future can eat it with a park of its own,
    // and so can a nested block_on, so each call keeps its own flag for the wake.
    let wake = Arc::new(ThreadWake {
        thread: thread::current(),
        notified: AtomicBool::new(false),
    });
    let waker = Waker::from(wake.clone());
    let mut context = Context::from_waker(&waker);
    let mut future = core::pin::pin!(future);

    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }

        while !wake.notified.swap(false, Ordering::Acquire) {
            thread::park();
        }
    }
}

#[cfg(not(target_family = "wasm"))]
pub async fn sleep_until(deadline: std::time::Instant) {
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());

        if remaining.is_zero() {
            return;
        }

        futures_timer::Delay::new(remaining.min(std::time::Duration::from_secs(86_400))).await;
    }
}
