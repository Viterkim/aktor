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
) -> impl embassy::AktorDefinition<embassy::Handle<State, ()>> {
    AktorNew {
        name: name.into(),
        kind: AktorKind::EmbassyLocal(|_| Err(((), "group driver already running".into()))),
        start: AktorStart::Ready(async || State {
            text: String::new(),
        }),
        end,
        hooks: AktorHooks::NONE,
        capacity: 1,
    }
}

async fn listening(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), CheckErr> {
    let (opening, closing) = manual::launch(
        lines("lines", async |_| ()),
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let (actors, _) = opening.await.er("start listener")?;
        let actor = actors.1.clone();
        let value = append(&actor, Line("ordinary startup".into()))
            .await
            .er("listener append");

        let report = actors.close_now().await;
        assert!(!report.failed(), "{report}");
        value
    };

    let (report, value) = join(closing, work).await;

    if report.er("listener callback")?.failed() || value? != "ordinary startup" {
        er_bail!("listener shutdown");
    }

    Ok(())
}

async fn grouped(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), CheckErr> {
    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();

    let (opening, closing) = manual::launch(
        lines("lines", async move |_| cleanup.set(true)),
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let (group, _) = opening.await.er("start grouped actor")?;
        let actor = group.1.clone();
        let value = async {
            let (sender, mut results) = append::latest(&actor);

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
            ErOk::<_, CheckErr>(17)
        }
        .await;

        group.close_now();
        value
    };
    let (report, value) = join(closing, work).await;

    if report.er("group callback")?.failed() {
        er_bail!("local group");
    }

    if value? != 17 || !cleaned.get() {
        er_bail!("local group cleanup");
    }

    let (opening, closing) = manual::launch(
        lines("stuck cleanup", async |_| core::future::pending().await),
        core::time::Duration::from_micros(10),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let (group, _) = opening.await.er("start grouped actor")?;
        let actor = group.1.clone();
        let result = async {
            append(&actor, Line("a".into()))
                .await
                .er("timeout append")?;
            ErOk::<_, CheckErr>(())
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

async fn timeout_limits(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), CheckErr> {
    while embassy_time::Instant::now().as_ticks() == 0 {
        yield_once().await;
    }

    let kept = Rc::new(Cell::new(false));
    let saw = kept.clone();
    let (opening, closing) = manual::launch(
        lines("timeouts", async move |state| {
            saw.set(state.text == "akept")
        }),
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let (group, _) = opening.await.er("start timeouts")?;
        let actor = group.1.clone();
        let result = async {
            let started = Rc::new(Signal::new());
            let release = Rc::new(Signal::new());
            let holding = hold(&actor, started.clone(), release.clone()).send().await;
            started.wait().await;

            // The actor sits in `hold`, so `kept` stays queued while the timeouts run.
            let mut reply = append(&actor, Line("kept".into())).send().await;
            let mut context = Context::from_waker(Waker::noop());

            let mut request =
                Box::pin(append(&actor, Line("unqueued".into())).timeout(std::time::Duration::MAX));

            for _ in 0..2 {
                if request.as_mut().poll(&mut context).is_ready() {
                    er_bail!("huge request timeout expired");
                }
            }

            drop(request);

            let mut timeout = Box::pin(reply.timeout(std::time::Duration::MAX));

            for _ in 0..2 {
                if timeout.as_mut().poll(&mut context).is_ready() {
                    er_bail!("huge reply timeout expired");
                }
            }

            drop(timeout);

            #[cfg(target_family = "wasm")]
            for duration in [
                std::time::Duration::from_nanos(1),
                std::time::Duration::from_millis(1),
            ] {
                let ticks = duration
                    .as_nanos()
                    .saturating_mul(u128::from(embassy_time::TICK_HZ))
                    .div_ceil(1_000_000_000) as u64;
                let mut timeout = Box::pin(reply.timeout(duration));

                if timeout.as_mut().poll(&mut context).is_ready() {
                    er_bail!("positive timeout expired on first poll");
                }

                TICKS.fetch_add(ticks - 1, std::sync::atomic::Ordering::Relaxed);

                if timeout.as_mut().poll(&mut context).is_ready() {
                    er_bail!("positive timeout lost its clock tick");
                }

                TICKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                let Poll::Ready(Err(error)) = timeout.as_mut().poll(&mut context) else {
                    er_bail!("positive timeout did not expire");
                };

                if error.duration != duration {
                    er_bail!("reply timeout lost its duration");
                }
            }

            let error = append(&actor, Line("unqueued".into()))
                .timeout(std::time::Duration::ZERO)
                .await
                .err()
                .er("zero request timeout")?;

            if !error.duration.is_zero() {
                er_bail!("expected a zero timeout");
            }

            let error = reply
                .timeout(std::time::Duration::ZERO)
                .await
                .err()
                .er("zero reply timeout")?;

            if !error.duration.is_zero() {
                er_bail!("expected a zero timeout");
            }
            drop(reply);
            release.signal(());
            drop(holding);
            ErOk::<_, CheckErr>(())
        }
        .await;

        drop(actor);
        group.close_now();
        result
    };
    let (report, result) = join(closing, work).await;
    result?;

    if report.er("timeout callback")?.failed() || !kept.get() {
        er_bail!("timed out operation was lost");
    }

    Ok(())
}

async fn local_setup(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), CheckErr> {
    use aktor::message::LocalFuture;

    let tasks: Rc<RefCell<Vec<LocalFuture<'static, ()>>>> = Rc::new(RefCell::new(Vec::new()));
    let spawner = tasks.clone();
    let cleaned = Rc::new(Cell::new(false));
    let ended = cleaned.clone();
    let work = async move {
        let actors = aktor_start(AktorSetup {
            #[cfg(target_family = "wasm")]
            producer,
            actors: AktorNew {
                name: "host executor".into(),
                kind: AktorKind::Local::<local::clock::Embassy, _, _>(move |future| {
                    spawner.borrow_mut().push(future);
                    Ok::<(), ((), String)>(())
                }),
                start: AktorStart::Ready(async || State {
                    text: String::new(),
                }),
                end: async move |_: State| {
                    ended.set(true);
                },
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: |_| {},
            grace: core::time::Duration::from_secs(5),
        });
        let (actors, _) = actors.await.er("host setup")?;

        let (input, mut output) = append::latest(&actors);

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

        if append(&actors, Line("c".into())).await.er("host append")? != "bc" {
            er_bail!("host ordinary input");
        }

        let report = actors.close_now().await;

        if report.failed() {
            er_bail!("host cleanup report");
        }

        ErOk::<_, CheckErr>(())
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
    .await?;
    timeout_limits(
        #[cfg(target_family = "wasm")]
        producer,
    )
    .await?;

    let cleaned = Rc::new(Cell::new(false));
    let cleanup = cleaned.clone();
    let (opening, closing) = manual::launch(
        AktorNew {
            name: "lines".into(),
            kind: AktorKind::EmbassyLocal(|_| Err(((), "group driver already running".into()))),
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
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );

    let client = async {
        let (group, _) = opening.await.er("setup")?;
        let actor = group.1.clone();

        let AppendErr = append(&actor, Line(String::new()))
            .await
            .err()
            .er("domain error")?
            .top;

        let started = Rc::new(Signal::new());
        let release = Rc::new(Signal::new());
        let running = hold(&actor, started.clone(), release.clone()).send().await;

        started.wait().await;

        drop(append(&actor, Line("b".into())).send().await);

        let waiting = append(&actor, Line("c".into()));

        release.signal(());

        if running.await != "a" {
            er_bail!("running output");
        }

        if waiting.send().await.await.er("queued call")? != "abc" {
            er_bail!("queued output");
        }

        let last = append(&actor, Line("d".into())).send().await;
        group.close_now();
        drop(actor);

        if last.await.er("last call")? != "abcd" {
            er_bail!("last output");
        }

        ErOk::<_, CheckErr>(())
    };

    let (report, client) = join(closing, client).await;
    client?;

    if report.er("close callback")?.failed() || !cleaned.get() {
        er_bail!("cleanup");
    }

    let (opening, closing) = manual::launch(
        AktorNew {
            name: "backup".into(),
            kind: AktorKind::EmbassyLocal(|_| Err(((), "group driver already running".into()))),
            start: AktorStart::Ready(async || ()),
            end: async |()| -> Result<(), (AppendErr, String)> {
                er_bail!(AppendErr, "backup folder is read only")
            },
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        core::time::Duration::from_secs(5),
        async |_| (),
        #[cfg(target_family = "wasm")]
        producer,
    );
    let work = async {
        let (group, _) = opening.await.er("start backup")?;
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
    .await?;
    grouped(
        #[cfg(target_family = "wasm")]
        producer,
    )
    .await?;
    Ok(())
}

#[cfg(target_family = "wasm")]
pub fn check(
    #[cfg(target_family = "wasm")] producer: core::num::NonZeroU128,
) -> ErResult<(), CheckErr> {
    let mut exercise = Box::pin(exercise(
        #[cfg(target_family = "wasm")]
        producer,
    ));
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
    let mut exercise = Box::pin(exercise(
        #[cfg(target_family = "wasm")]
        producer,
    ));

    loop {
        if let Poll::Ready(result) = exercise.as_mut().poll(&mut context) {
            return result;
        }

        let remaining = deadline.saturating_duration_since(Instant::now());

        if remaining.is_zero() {
            er_bail!("executor did not finish");
        }

        thread::park_timeout(remaining);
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
