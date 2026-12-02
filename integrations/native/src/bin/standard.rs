#[path = "../../../cli.rs"]
mod cli;

use aktor::*;
use cli::Report;
use std::{cell::Cell, process::ExitCode, rc::Rc, sync::mpsc, thread, time::Duration};

struct Counter(Rc<Cell<u32>>);

#[aktor(latest)]
async fn add(counter: &mut Counter, by: u32) -> Result<u32, &'static str> {
    if by == 0 {
        return Err("give me something");
    }

    counter.0.set(counter.0.get() + by);
    Ok(counter.0.get())
}

#[aktor]
async fn read(value: &u32) -> u32 {
    *value
}

fn check() -> Result<(), Report> {
    executor::block_on(async {
        let attempt = aktor_start(AktorSetup {
            actors: AktorNew {
                name: "typed startup".into(),
                kind: AktorKind::StdThread(AktorStuck::Kill),
                start: AktorStart::Try(async || {
                    Err::<Counter, _>(((), String::from("storage refused")))
                }),
                end: (),
                hooks: AktorHooks::NONE,
                capacity: 32,
            },
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let failed = attempt.await;

        match failed {
            Err((AktorStartError::Initializer { error: () }, text)) => {
                assert!(text.contains("storage refused"));
            }
            _ => return Err("typed startup lost its data".into()),
        }

        let caller = thread::current().id();
        let (end, ended) = mpsc::channel();
        let (tick, ticked) = mpsc::channel();
        let actors = aktor_start(AktorSetup {
            actors: (
                AktorNew {
                    name: "counter".into(),
                    kind: AktorKind::StdThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async move || {
                        assert_ne!(thread::current().id(), caller);
                        Counter(Rc::new(Cell::new(0)))
                    }),
                    end: async move |counter: Counter| {
                        end.send(counter.0.get())
                            .map_err(|error| ((), error.to_string()))
                    },
                    hooks: AktorHooks {
                        intervals: vec![AktorInterval::new(
                            Duration::from_millis(1),
                            async move |_: &mut Counter| {
                                // The test only waits for the first tick.
                                let _ = tick.send(());
                            },
                        )],
                        before_each: (),
                        after_each: (),
                    },
                    capacity: 32,
                },
                AktorNew {
                    name: "sibling".into(),
                    kind: AktorKind::StdThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || 0_u32),
                    end: (),
                    hooks: AktorHooks::NONE,
                    capacity: 32,
                },
            ),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: AktorGroupStuck::KeepRunning,
            },
        });
        let (actors, _) = actors.await?;

        ticked
            .recv_timeout(Duration::from_secs(1))
            .map_err(|error| Report(error.to_string()))?;

        assert_eq!(add(&actors.0, 3).await.unwrap(), 3);
        assert_eq!(add(&actors.0, 0).await, Err("give me something"));

        let (input, mut output) = add::latest(&actors.0);

        input.send(4);

        executor::sleep_until(std::time::Instant::now() + Duration::from_millis(10)).await;
        assert_eq!(read(&actors.1).await, 0);

        let (runner, (_, opened)) = aktor_run(
            &actors,
            AktorRunnerSetup {
                actors: (
                    AktorNew {
                        name: "source".into(),
                        kind: AktorKind::StdThread(AktorStuck::Kill),
                        start: AktorStart::Ready(async || 17_u32),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 1,
                    },
                    AktorNew {
                        name: "reader".into(),
                        kind: AktorKind::StdThread(AktorStuck::Kill),
                        start: AktorStart::Opened(async |source: Aktor<u32>| {
                            let initial = read(&source).await;
                            ((), initial)
                        }),
                        end: (),
                        hooks: AktorHooks::NONE,
                        capacity: 1,
                    },
                ),
                grace: Duration::from_secs(5),
                on_close: |_| {},
            },
        )
        .await?;
        assert_eq!(opened, 17);

        runner.close_now();
        runner.wait_until_closed().await;
        assert!(matches!(read(&runner.0).await, Err(AktorRunnerEnded)));

        actors.close_now();
        let report = actors.wait_until_closed().await;

        assert!(!report.failed(), "{report}");
        assert_eq!(output.next().await, Some(Ok(7)));
        assert_eq!(output.next().await, None);
        assert_eq!(ended.recv().unwrap(), 7);
        drop(input);
        Ok(())
    })
}

fn main() -> ExitCode {
    cli::exit(check())
}

#[cfg(test)]
mod tests {
    use er::*;

    #[test]
    fn counter() -> ErTest {
        super::check().map_err(|error| error.0).er_test()
    }
}
