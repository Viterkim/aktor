use aktor::*;
use embassy_sync::{blocking_mutex::raw::NoopRawMutex, signal::Signal};
use er::*;
use futures_util::future::join;
use std::{
    cell::{Cell, RefCell},
    future::{Future, poll_fn},
    rc::Rc,
    task::{Context, Poll, Waker},
};

#[path = "../../../aktor/tests/support/local_group.rs"]
mod manual;

struct State {
    text: String,
}

struct Line(String);

#[derive(Er)]
pub struct CheckErr(pub &'static str);

#[derive(Er)]
struct AppendErr;

#[aktor(latest)]
async fn append(state: &mut State, line: Line) -> ErResult<String, AppendErr> {
    if line.0.is_empty() {
        er_bail!(());
    }

    state.text.push_str(&line.0);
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
static TICKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[cfg(target_family = "wasm")]
impl embassy_time_driver::Driver for Clock {
    fn now(&self) -> u64 {
        TICKS.load(std::sync::atomic::Ordering::Relaxed)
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
        start: AktorStart::Ready(async || State {
            text: String::new(),
        }),
        end,
    }
    .capacity(1)
}

#[derive(Er)]
struct ListeningErr(&'static str);
async fn listening(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), ListeningErr> {
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(lines("lines", async |_| ()), ()).await,
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let app = opening.await.er("start listener")?;
        let value = append(&app, Line("ordinary startup".into()))
            .await
            .er::<ListeningErr>("listener append");

        app.close_now();
        value
    };

    let (report, value) = join(closing, work).await;

    let closed = report.map(AktorShutdownReport::into_result).transpose();
    let (value, callback) = er_all!("listener", [value, closed])?;
    callback.er("listener callback")?;

    if value != "ordinary startup" {
        er_bail!("listener append returned the wrong value");
    }

    Ok(())
}

#[derive(Er)]
struct GroupedErr(&'static str);
async fn grouped(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), GroupedErr> {
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();

    let cleaning = lines("lines", async move |_| cleanup.set(true));
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(cleaning, ()).await,
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let group = opening.await.er("start grouped actor")?;
        let value = async {
            let (sender, mut results) = append::latest(&group);

            sender.send(Line("b".into()));
            sender.send(Line("c".into()));
            drop(sender);
            assert_eq!(
                results
                    .next()
                    .await
                    .er("latest ended")?
                    .er("latest append")?,
                "c"
            );
            assert!(results.next().await.is_none());
            ErOk::<_, GroupedErr>(())
        }
        .await;

        group.close_now();
        value
    };
    let (report, value) = join(closing, work).await;

    let closed = report.map(AktorShutdownReport::into_result).transpose();
    let (_, callback) = er_all!("local group", [value, closed])?;
    callback.er("group callback")?;

    if !cleaned.get() {
        er_bail!("local group cleanup");
    }

    let stuck = lines("stuck cleanup", async |_| core::future::pending().await);
    let (opening, closing) = manual::launch(
        local::clock::Embassy,
        async |app| app.start(stuck, ()).await,
        core::time::Duration::from_micros(10),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let group = opening.await.er("start grouped actor")?;
        let result = async {
            append(&group, Line("a".into()))
                .await
                .er("timeout append")?;
            ErOk::<_, GroupedErr>(())
        }
        .await;

        group.close_now();
        result
    };
    let (timed, result) = join(closing, work).await;
    result?;

    if !timed.er("timeout callback")?.failed() {
        er_bail!("group timeout outcome");
    }

    Ok(())
}

#[derive(Er)]
struct LocalSetupErr(&'static str);
async fn local_setup(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), LocalSetupErr> {
    use aktor::message::LocalFuture;

    let tasks: Rc<RefCell<Vec<LocalFuture<'static, ()>>>> = Rc::new(RefCell::new(Vec::new()));
    let spawner = tasks.clone();
    let cleaned = Rc::new(Cell::new(false));
    let ended = cleaned.clone();
    let host = AktorNew {
        name: "host executor".into(),
        kind: AktorKind::Local,
        start: AktorStart::Ready(async || State {
            text: String::new(),
        }),
        end: async move |_: State| {
            ended.set(true);
        },
    };
    let work = async move {
        let app = aktor_main(AktorLocalMainSetup {
            #[cfg(target_family = "wasm")]
            producer,
            clock: local::clock::Embassy,
            spawn: move |future| spawner.borrow_mut().push(future),
            start: async |app| app.start(host, ()).await,
            on_close: |_| {},
            grace: core::time::Duration::from_secs(5),
        })
        .await
        .er("host setup")?;

        let (input, mut output) = append::latest(&app);

        input.send(Line("a".into()));
        input.send(Line("b".into()));

        let latest = output
            .next()
            .await
            .er("host latest ended")?
            .er("host latest append")?;

        if latest != "b" {
            er_bail!("host latest input");
        }

        if append(&app, Line("c".into())).await.er("host append")? != "bc" {
            er_bail!("host ordinary input");
        }

        app.close_now().await.into_result().er("host cleanup")?;

        ErOk::<_, LocalSetupErr>(())
    };

    let mut work = Box::pin(work);

    poll_fn(|cx| {
        let result = work.as_mut().poll(cx);
        let mut active = core::mem::take(&mut *tasks.borrow_mut());

        active.retain_mut(|task| task.as_mut().poll(cx).is_pending());
        tasks.borrow_mut().extend(active);
        result
    })
    .await?;

    if !cleaned.get() {
        er_bail!("host cleanup");
    }

    Ok(())
}

async fn exercise(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), CheckErr> {
    local_setup(
        #[cfg(target_family = "wasm")]
        producer,
    )
    .await
    .er("local_setup")?;

    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let lines = AktorNew {
        name: "lines".into(),
        kind: AktorKind::EmbassyLocal,
        start: AktorStart::Ready(async || {
            yield_once().await;
            State {
                text: String::new(),
            }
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
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );

    let client = async {
        let group = opening.await.er("setup")?;
        let actor = (*group).clone();

        let AppendErr = append(&actor, Line(String::new()))
            .await
            .err()
            .er("domain error")?
            .top;

        let started = Rc::new(Signal::new());
        let release = Rc::new(Signal::new());
        let running = hold(&actor, started.clone(), release.clone()).push();

        started.wait().await;

        drop(append(&actor, Line("b".into())).push());

        let waiting = append(&actor, Line("c".into()));

        release.signal(());

        if running.await != "a" {
            er_bail!("running output");
        }

        if waiting.await.er("queued call")? != "abc" {
            er_bail!("queued output");
        }

        let last = append(&actor, Line("d".into())).push();
        group.close_now();
        drop(actor);

        if last.await.er("last call")? != "abcd" {
            er_bail!("last output");
        }

        ErOk::<_, CheckErr>(())
    };

    let (report, client) = join(closing, client).await;
    let closed = report.map(AktorShutdownReport::into_result).transpose();
    let (_, callback) = er_all!("actor calls", [client, closed])?;
    callback.er("close callback")?;

    if !cleaned.get() {
        er_bail!("cleanup");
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
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let group = opening.await.er("start backup")?;
        group.close_now();
        ErOk::<_, CheckErr>(())
    };
    let (report, result) = join(closing, work).await;
    result?;

    if !report
        .er("backup callback")?
        .to_string()
        .contains("backup folder is read only")
    {
        er_bail!("cleanup diagnostics");
    }

    listening(
        #[cfg(target_family = "wasm")]
        producer,
    )
    .await
    .er("listening")?;
    grouped(
        #[cfg(target_family = "wasm")]
        producer,
    )
    .await
    .er("grouped")?;
    Ok(())
}

#[cfg(target_family = "wasm")]
pub fn check(producer: core::num::NonZeroU128) -> ErResult<(), CheckErr> {
    let mut exercise = Box::pin(exercise(producer));
    let mut context = Context::from_waker(Waker::noop());

    for _ in 0..128 {
        match exercise.as_mut().poll(&mut context) {
            Poll::Ready(result) => return result,
            Poll::Pending => {
                TICKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    er_bail!("executor did not finish")
}

#[cfg(not(target_family = "wasm"))]
pub fn check() -> ErResult<(), CheckErr> {
    use std::{
        sync::Arc,
        task::Wake,
        thread,
        time::{Duration, Instant},
    };

    struct Wakeup(thread::Thread);
    impl Wake for Wakeup {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    let waker = Waker::from(Arc::new(Wakeup(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut exercise = Box::pin(exercise());

    loop {
        if let Poll::Ready(result) = exercise.as_mut().poll(&mut context) {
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
    let Some(producer) = core::num::NonZeroU128::new((u128::from(high) << 64) | u128::from(low))
    else {
        return 1;
    };
    u32::from(check(producer).is_err())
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
