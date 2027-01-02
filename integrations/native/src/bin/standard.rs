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

fn check() -> Result<(), Report> {
    aktor_block_on(async {
        let app = aktor_app(AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        });

        let refused = AktorNew {
            name: "typed startup".into(),
            kind: AktorKind::StdThread,
            start: AktorStart::Try(async || {
                Err::<Counter, _>(((), String::from("storage refused")))
            }),
            end: (),
        };
        match aktor_start(&app, refused).await {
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
            kind: AktorKind::StdThread,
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
            kind: AktorKind::StdThread,
            start: AktorStart::Ready(async || 0_u32),
            end: (),
        };
        let counter = aktor_start(&app, counter).await?;
        let sibling = aktor_start(&app, sibling).await?;

        ticked
            .recv_timeout(Duration::from_secs(1))
            .map_err(|error| Report(error.to_string()))?;

        assert_eq!(add(&counter, 3).await.unwrap(), 3);
        assert_eq!(add(&counter, 0).await, Err("give me something"));

        let (input, mut output) = add::latest(&counter);
        input.send(4);

        assert_eq!(read(&sibling).await, 0);

        let runner = aktor_runner(AktorRunnerSetup::InApp {
            app: &app,
            on_close: AktorOnClose::Return,
        });
        let source = AktorNew {
            name: "source".into(),
            kind: AktorKind::StdThread,
            start: AktorStart::Ready(async || 17_u32),
            end: (),
        };
        let source = aktor_start(&runner, source).await?;

        let inside = runner.inside(&source);
        let reader = AktorNew {
            name: "reader".into(),
            kind: AktorKind::StdThread,
            start: AktorStart::Opened(async move || AktorOpened {
                state: (),
                opened: read(&inside).await,
            }),
            end: (),
        };
        let (_, opened) = aktor_start(&runner, reader).await?;
        assert_eq!(opened, 17);

        runner.close_now().await?;
        assert_eq!(read(&source).await, Err(AktorRunnerEnded));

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
