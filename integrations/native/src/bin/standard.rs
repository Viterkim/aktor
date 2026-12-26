#[path = "../../../cli.rs"]
mod cli;

use aktor::*;
use cli::Report;
use std::{cell::Cell, process::ExitCode, rc::Rc, sync::mpsc, thread, time::Duration};

struct Counter(Rc<Cell<u32>>);

#[aktor]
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

struct App {
    counter: Aktor<Counter>,
    sibling: Aktor<u32>,
}

struct Source {
    source: AktorInRunner<Aktor<u32>>,
    opened: u32,
}

async fn boot(runner: &AktorRunnerStarting) -> AktorDone<Source> {
    let source = AktorNew {
        name: "source".into(),
        kind: AktorKind::StdThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || 17_u32),
        end: (),
    };
    let source = runner.start(source, ()).await;

    let reader = AktorNew {
        name: "reader".into(),
        kind: AktorKind::StdThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Opened(async |source: Aktor<u32>| {
            let initial = read(&source).await;
            AktorOpened {
                state: (),
                opened: initial,
            }
        }),
        end: (),
    };
    let (_, opened) = runner.start(reader, &source).await;

    AktorDone(Source { source, opened })
}

fn check() -> Result<(), Report> {
    aktor_block_on(async {
        let refused = AktorNew {
            name: "typed startup".into(),
            kind: AktorKind::StdThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Try(async || {
                Err::<Counter, _>(((), String::from("storage refused")))
            }),
            end: (),
        };
        let attempt = aktor_main(AktorMainSetup {
            start: async |app| app.start(refused, ()).await,
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        });
        match attempt.await {
            Err((AktorStartError::Failed(()), text)) => {
                assert!(text.contains("storage refused"), "{text}");
            }
            _ => return Err("typed startup lost its data".into()),
        }

        let caller = thread::current().id();
        let (end, ended) = mpsc::channel();
        let (tick, ticked) = mpsc::channel();
        let counter = AktorNew {
            name: "counter".into(),
            kind: AktorKind::StdThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async move || {
                assert_ne!(thread::current().id(), caller);
                Counter(Rc::new(Cell::new(0)))
            }),
            end: async move |counter: Counter| {
                end.send(counter.0.get())
                    .map_err(|error| ((), error.to_string()))
            },
        }
        .hooks(AktorHooks {
            intervals: vec![AktorInterval::new(
                Duration::from_millis(1),
                async move |_: &mut Counter| {
                    let _ = tick.send(());
                },
            )],
            ..AktorHooks::NONE
        });
        let sibling = AktorNew {
            name: "sibling".into(),
            kind: AktorKind::StdThread {
                stuck: AktorStuck::Cancel,
            },
            start: AktorStart::Ready(async || 0_u32),
            end: (),
        };
        let app = aktor_main(AktorMainSetup {
            start: async |app| {
                let counter = app.start(counter, ()).await;
                let sibling = app.start(sibling, ()).await;

                AktorDone(App { counter, sibling })
            },
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        })
        .await?;

        ticked
            .recv_timeout(Duration::from_secs(1))
            .map_err(|error| Report(error.to_string()))?;

        assert_eq!(add(&app.counter, 3).await.unwrap(), 3);
        assert_eq!(add(&app.counter, 0).await, Err("give me something"));

        let (input, mut output) = add::latest(&app.counter);

        input.send(4);

        assert_eq!(read(&app.sibling).await, 0);

        let runner = aktor_runner(
            &app,
            AktorRunnerSetup {
                start: boot,
                on_close: AktorOnClose::ToApp,
                grace: AktorGrace::Own(Duration::from_secs(5)),
            },
        )
        .await?;
        assert_eq!(runner.opened, 17);

        runner.close_now().await?;
        assert!(matches!(read(&runner.source).await, Err(AktorRunnerEnded)));

        app.close_now().await?;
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
