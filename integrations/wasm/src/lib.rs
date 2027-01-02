#[path = "../../../aktor/tests/support/local_group.rs"]
mod manual;

use aktor::{message::LocalFuture, *};
use embassy_sync::{blocking_mutex::raw::NoopRawMutex, signal::Signal};
use er::*;
use futures_util::future::join;
#[cfg(target_family = "wasm")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    cell::{Cell, RefCell},
    future::{Future, pending, poll_fn},
    num::NonZeroU128,
    pin::pin,
    rc::Rc,
    task::{Context, Poll, Waker},
    time::Duration,
};
#[cfg(not(target_family = "wasm"))]
use std::{sync::Arc, task::Wake, thread, time::Instant};

#[derive(Default)]
struct State {
    text: String,
}

#[derive(Er)]
pub struct CheckErr(pub &'static str);

#[derive(Er)]
struct AppendErr;

#[aktor]
async fn append(state: &mut State, line: String) -> ErResult<String, AppendErr> {
    if line.is_empty() {
        er_bail!(());
    }

    state.text.push_str(&line);
    Ok(state.text.clone())
}

#[aktor]
async fn hold(
    state: &mut State,
    started: Rc<Signal<NoopRawMutex, ()>>,
    release: Rc<Signal<NoopRawMutex, ()>>,
) -> String {
    started.signal(());
    release.wait().await;
    state.text.push('a');
    state.text.clone()
}

async fn yield_once() {
    let mut yielded = false;

    poll_fn(|context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

#[cfg(target_family = "wasm")]
struct Clock;
#[cfg(target_family = "wasm")]
static TICKS: AtomicU64 = AtomicU64::new(0);
#[cfg(target_family = "wasm")]
impl embassy_time_driver::Driver for Clock {
    fn now(&self) -> u64 {
        TICKS.load(Ordering::Relaxed)
    }

    fn schedule_wake(&self, _: u64, waker: &Waker) {
        waker.wake_by_ref();
    }
}
#[cfg(target_family = "wasm")]
embassy_time_driver::time_driver_impl!(static CLOCK:Clock=Clock);

fn lines(
    name: &str,
    end: impl AsyncFnOnce(State) + 'static,
) -> impl embassy::AktorDefinition<AktorEmbassy<State>> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || State::default()),
        end,
    }
    .capacity(1)
}

#[derive(Er)]
struct ListeningErr(&'static str);
async fn listening(failure_ids: NonZeroU128) -> ErResult<(), ListeningErr> {
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(lines("lines", async |_| ()), ()).await,
        Duration::from_secs(5),
        async |_| (),
        failure_ids,
    );
    let work = async {
        let app = opening.await.er("start listener")?;
        let value = append(&app, "ordinary startup".into())
            .await
            .er::<ListeningErr>("listener append");

        app.close_now();
        value
    };

    let (closed, value) = join(closing, work).await;

    let closed = closed.transpose();
    let (value, callback) = er_all!("listener", [value, closed])?;
    callback.er("listener callback")?;

    if value != "ordinary startup" {
        er_bail!("listener append returned the wrong value");
    }

    Ok(())
}

#[derive(Er)]
struct GroupedErr(&'static str);
async fn grouped(failure_ids: NonZeroU128) -> ErResult<(), GroupedErr> {
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();

    let cleaning = lines("lines", async move |_| cleanup.set(true));
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(cleaning, ()).await,
        Duration::from_secs(5),
        async |_| (),
        failure_ids,
    );
    let work = async {
        let group = opening.await.er("start grouped actor")?;
        let value = async {
            let (sender, mut results) = append::latest(&group);
            sender.send("b".into());
            sender.send("c".into());
            drop(sender);

            let latest = results
                .next()
                .await
                .er("latest ended")?
                .er("latest append")?;
            assert_eq!(latest, "c");
            assert!(results.next().await.is_none());
            ErOk::<_, GroupedErr>(())
        }
        .await;

        group.close_now();
        value
    };
    let (closed, value) = join(closing, work).await;

    let closed = closed.transpose();
    let (_, callback) = er_all!("local group", [value, closed])?;
    callback.er("group callback")?;

    if !cleaned.get() {
        er_bail!("local group cleanup did not run");
    }

    let stuck = lines("stuck cleanup", async |_| pending().await);
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(stuck, ()).await,
        Duration::from_micros(10),
        async |_| (),
        failure_ids,
    );
    let work = async {
        let group = opening.await.er("start grouped actor")?;
        let result = append(&group, "a".into())
            .await
            .er::<GroupedErr>("timeout append");

        group.close_now();
        result
    };
    let (timed, result) = join(closing, work).await;
    result?;

    if timed.er("timeout callback")?.is_ok() {
        er_bail!("group reported success after timeout");
    }

    Ok(())
}

#[derive(Er)]
struct LocalSetupErr(&'static str);
async fn local_setup(failure_ids: NonZeroU128) -> ErResult<(), LocalSetupErr> {
    let tasks: Rc<RefCell<Vec<LocalFuture<'static, ()>>>> = Rc::new(RefCell::new(Vec::new()));
    let spawner = tasks.clone();
    let cleaned = Rc::new(Cell::new(false));
    let ended = cleaned.clone();
    let host = AktorNew {
        name: "host executor".into(),
        kind: AktorKind::Local,
        start: AktorStart::Ready(async || State::default()),
        end: async move |_: State| {
            ended.set(true);
        },
    };
    let work = async move {
        let app = aktor_local_app(AktorLocalAppSetup {
            on_failure: |(_, report)| std::eprintln!("{report}"),
            failure_ids,
            clock: local::clock::Embassy,
            spawn: move |future| spawner.borrow_mut().push(future),
            start: async |app| app.start(host, ()).await,
            on_close: |_| {},
            grace: AktorLimit::For(Duration::from_secs(5)),
        })
        .await
        .er("host setup")?;

        let (input, mut output) = append::latest(&app);
        input.send("a".into());
        input.send("b".into());

        let latest = output
            .next()
            .await
            .er("host latest ended")?
            .er("host latest append")?;

        if latest != "b" {
            er_bail!("expected b from the latest call");
        }

        if append(&app, "c".into()).await.er("host append")? != "bc" {
            er_bail!("expected bc after appending c");
        }

        app.close_now().await.er("host cleanup")?;

        ErOk::<_, LocalSetupErr>(())
    };

    let mut work = pin!(work);
    poll_fn(|cx| {
        let result = work.as_mut().poll(cx);
        let mut active = tasks.take();

        active.retain_mut(|task| task.as_mut().poll(cx).is_pending());
        tasks.borrow_mut().extend(active);
        result
    })
    .await?;

    if !cleaned.get() {
        er_bail!("host cleanup did not run");
    }

    Ok(())
}

async fn exercise(failure_ids: NonZeroU128) -> ErResult<(), CheckErr> {
    local_setup(failure_ids).await.er("local_setup")?;

    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let lines = AktorNew {
        name: "lines".into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || {
            yield_once().await;
            State::default()
        }),
        end: async move |state: State| {
            yield_once().await;
            cleanup.set(state.text == "abcd");
        },
    }
    .capacity(1);
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(lines, ()).await,
        Duration::from_secs(5),
        async |_| (),
        failure_ids,
    );

    let client = async {
        let group = opening.await.er("setup")?;
        let actor = (*group).clone();

        let AppendErr = append(&actor, String::new())
            .await
            .err()
            .er("domain error")?
            .top;

        let started = Rc::new(Signal::new());
        let release = Rc::new(Signal::new());
        let running = hold(&actor, started.clone(), release.clone()).push();

        started.wait().await;
        drop(append(&actor, "b".into()).push());
        let waiting = append(&actor, "c".into());
        release.signal(());

        if running.await != "a" {
            er_bail!("expected a from the running call");
        }

        if waiting.await.er("queued call")? != "abc" {
            er_bail!("expected abc from the queued call");
        }

        let last = append(&actor, "d".into()).push();
        group.close_now();
        drop(actor);

        if last.await.er("last call")? != "abcd" {
            er_bail!("expected abcd from the last call");
        }

        ErOk::<_, CheckErr>(())
    };

    let (closed, client) = join(closing, client).await;
    let closed = closed.transpose();
    let (_, callback) = er_all!("actor calls", [client, closed])?;
    callback.er("close callback")?;

    if !cleaned.get() {
        er_bail!("cleanup did not run");
    }

    #[derive(Er)]
    struct BackupErr(&'static str);

    let backup = AktorNew {
        name: "backup".into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || ()),
        end: async |()| -> ErResult<(), BackupErr> { er_bail!("backup folder is read only") },
    };
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(backup, ()).await,
        Duration::from_secs(5),
        async |_| (),
        failure_ids,
    );
    let work = async {
        let group = opening.await.er("start backup")?;
        group.close_now();
        ErOk::<_, CheckErr>(())
    };
    let (closed, result) = join(closing, work).await;
    result?;

    let closed = closed.er("backup callback")?;
    if !closed.is_err_and(|(_, report)| report.contains("backup folder is read only")) {
        er_bail!("cleanup report omitted the backup folder error");
    }

    listening(failure_ids).await.er("listening")?;
    grouped(failure_ids).await.er("grouped")?;
    Ok(())
}

#[cfg(target_family = "wasm")]
pub fn check(failure_ids: NonZeroU128) -> ErResult<(), CheckErr> {
    let mut work = Box::pin(exercise(failure_ids));
    let mut context = Context::from_waker(Waker::noop());

    for _ in 0..128 {
        match work.as_mut().poll(&mut context) {
            Poll::Ready(result) => return result,
            Poll::Pending => {
                TICKS.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    er_bail!("executor did not finish")
}

#[cfg(not(target_family = "wasm"))]
pub fn check() -> ErResult<(), CheckErr> {
    struct ThreadWake(thread::Thread);
    impl Wake for ThreadWake {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut work = core::pin::pin!(exercise(NonZeroU128::MIN));

    loop {
        if let Poll::Ready(result) = work.as_mut().poll(&mut context) {
            return result;
        }

        thread::park_timeout(deadline.saturating_duration_since(Instant::now()));

        if Instant::now() >= deadline {
            er_bail!("executor did not finish");
        }
    }
}

#[cfg(target_family = "wasm")]
#[unsafe(no_mangle)]
pub extern "C" fn aktor_check(high: u64, low: u64) -> u32 {
    let Some(failure_ids) = NonZeroU128::new((u128::from(high) << 64) | u128::from(low)) else {
        return 1;
    };
    u32::from(check(failure_ids).is_err())
}

#[cfg(test)]
mod tests {
    use er::*;

    #[test]
    fn local() -> ErTest {
        for _ in 0..4 {
            super::check()?;
        }

        Ok(())
    }
}
