#![cfg(all(feature = "tokio", feature = "macros", unix))]

//! This table is the rule, change it here first.
//!
//! Say `draw` awaits `load` and passes the error on with `?`. We ignore it if every cause ends
//! in a stop and we asked `draw` to stop. That includes stopping `draw` directly, closing or
//! dropping its runner and quitting the app (Ctrl+C and closing the window have to work the same).
//!
//! Report it if only `load`'s runner closed, a crash caused the stop or `draw` was `MustFinish`.

extern crate alloc;
extern crate std;

pub mod support;

use aktor::*;
use er::*;
use std::{
    boxed::Box,
    error::Error,
    fmt,
    future::pending,
    io::{BufRead, BufReader, Read},
    process::{Command, Stdio},
    string::{String, ToString},
    time::Duration,
    vec::Vec,
};
use support::{process::test_command, runner_setup, task_setup, thread_definition};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heard {
    Nothing,
    OnFailure,
    Fails,
}
use Heard::*;

const SHAPES: &[(&str, Heard)] = &[
    ("main awaits a task", Nothing),
    ("main awaits a job", Nothing),
    ("main awaits aktor_blocking", Nothing),
    ("main awaits a CantStop aktor_blocking", Nothing),
    ("main calls a runner", Nothing),
    ("main opens a runner", Nothing),
    ("main awaits two", Nothing),
    ("main reads latest() of a runner", Nothing),
    ("main waits in aktor_open", Nothing),
    ("main calls an actor that awaits it", Nothing),
    ("a runner's start awaits it", Nothing),
    ("an actor's start awaits it", Nothing),
    ("your error on a stop", Nothing),
    ("your std error with the stop as source", Nothing),
    ("your std error with the report in it", Nothing),
    ("your error on a printed stop", Nothing),
    ("a stop with something saved on it", Nothing),
    ("a boxed stop", Nothing),
    ("a shared stop", Nothing),
    ("disk full", Fails),
    ("disk full beside a stop", Fails),
    ("another answer that failed", Fails),
    ("your message says `it was stopped`", Fails),
    ("your message ends with our type's name", Fails),
    ("only the stop's name in your message", Fails),
    ("your error with a stop saved on it", Fails),
    ("a runner's failed save", Fails),
    ("a runner's MustFinish that passed on a stop", Fails),
    ("the same with your error on it", Fails),
    ("the same in your message", Fails),
    ("a task awaits a task", Nothing),
    ("a task awaits aktor_blocking", Nothing),
    ("a job awaits a task", Nothing),
    ("a thread calls a runner", Nothing),
    ("an actor's end awaits a task", Nothing),
    ("an OwnerCloses task awaits a task", Nothing),
    ("an OwnerFails task awaits a task", Nothing),
    ("a job has disk full", OnFailure),
    ("a task has disk full", OnFailure),
    ("a MustFinish task awaits a task", Fails),
    ("a MustFinish task awaits aktor_blocking", Fails),
    ("a MustFinish job calls a runner", Fails),
    ("a MustFinish job has disk full", Fails),
];

#[test]
fn quit() {
    if let Ok(case) = std::env::var("AKTOR_TEST_CASE") {
        let (end, shape) = case.split_once(", ").unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        return runtime.block_on(run(shape, end == "window"));
    }

    let mut wrong = Vec::new();
    for shapes in SHAPES.chunks(8) {
        std::thread::scope(|threads| {
            let started: Vec<_> = shapes
                .iter()
                .flat_map(|shape| ["ctrl+c", "window"].map(|end| (shape, end)))
                .map(|((shape, heard), end)| {
                    let quit = threads.spawn(move || quit_with(shape, end));
                    (shape, end, heard, quit)
                })
                .collect();

            for (shape, end, heard, quit) in started {
                let (got, output) = quit.join().unwrap();
                if got != Some(*heard) {
                    wrong.push(std::format!("{shape}, {end}: {got:?}\n{output}"));
                }
            }
        });
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn quit_with(shape: &str, end: &str) -> (Option<Heard>, String) {
    let mut app = test_command("quit")
        .env("AKTOR_TEST_CASE", std::format!("{end}, {shape}"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut lines = BufReader::new(app.stdout.take().unwrap()).lines();
    assert!(
        lines.any(|line| line.unwrap().ends_with("ready")),
        "{shape}"
    );
    if end == "ctrl+c" {
        std::thread::sleep(Duration::from_millis(100));
        let pid = app.id().to_string();
        let sent = Command::new("kill").args(["-INT", &pid]).status().unwrap();
        assert!(sent.success());
    }

    let mut errors = String::new();
    let mut stderr = app.stderr.take().unwrap();
    stderr.read_to_string(&mut errors).unwrap();
    let code = app.wait().unwrap().code();

    let (on_close, on_failure) = (errors.contains("ON_CLOSE"), errors.contains("ON_FAILURE"));
    let heard = match (code, on_close, on_failure) {
        (Some(0), false, false) => Some(Nothing),
        (Some(0), false, true) => Some(OnFailure),
        (Some(1), true, _) | (Some(1), _, true) => Some(Fails),
        _ => None,
    };
    (heard, std::format!("{code:?} {errors}"))
}

#[derive(Er)]
struct FilmErr;
#[derive(Er)]
struct DiskFull;

#[derive(Debug)]
struct Message(String);
impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl Error for Message {}

#[derive(Debug)]
struct Caused(AktorWentError);
impl fmt::Display for Caused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("couldn't load the film")
    }
}
impl Error for Caused {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

type App = AktorMain<Aktor<u32>>;

#[aktor]
async fn next_frame(frame: &mut u32) -> u32 {
    tokio::time::sleep(Duration::from_millis(5)).await;
    *frame += 1;
    *frame
}

fn load(app: &impl AktorOwner) -> AktorAnswer {
    let setup = task_setup("load", AktorAtStop::CanBeCut);
    aktor_task(app, setup, async |_| pending::<()>().await, AktorReturn).answer
}

#[derive(Er)]
struct WaitErr;
#[aktor]
async fn wait_for(_: &mut u32, film: AktorAnswer) -> ErResult<(), WaitErr> {
    film.await.er(())
}

async fn failed_close(app: &App) -> AktorClosed {
    let video = video(app).await;
    drop(video.spawn(load(&video), AktorAtStop::MustFinish));
    drop(load(app).await);
    video.close_now().await
}

fn slow_load(app: &App, at_stop: AktorAtStop) -> AktorAnswer {
    let slow = || std::thread::sleep(Duration::from_secs(20));
    aktor_blocking(app, "slow load", at_stop, slow)
}

async fn video(app: &App) -> AktorRunnerOf<u32> {
    let setup = runner_setup(async |runner| runner.start(thread_definition(0, 1), ()).await);
    aktor_runner(app, setup).await.unwrap()
}

async fn play(video: AktorRunnerOf<u32>) -> Result<(), AktorRunnerEnded> {
    loop {
        next_frame(&video).await?;
    }
}

async fn play_from_outside(video: AktorInRunner<Aktor<u32>>) -> Result<(), AktorRunnerEnded> {
    loop {
        next_frame(&video).await?;
    }
}

fn task<E: Send + 'static>(
    app: &App,
    at_stop: AktorAtStop,
    work: impl Future<Output = Result<(), (E, String)>> + Send + 'static,
) {
    aktor_task(app, task_setup("draw", at_stop), |_| work, AktorToApp);
}

fn disk_full() -> Result<(), (DiskFull, String)> {
    Err(er_new!(DiskFull).er_split())
}

async fn run(shape: &str, window: bool) {
    let setup = AktorMainSetup {
        start: async |app: &AktorMainStarting| app.start(thread_definition(0, 1), ()).await,
        on_failure: Box::new(|(_, report)| std::eprintln!("ON_FAILURE {report}")),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                std::eprintln!("ON_CLOSE {report}");
            }
        }),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::Exit,
    };
    let app = aktor_main(setup).await.unwrap();

    if window {
        let setup = AktorTaskSetup {
            if_it_ends: AktorIfItEnds::OwnerCloses,
            ..task_setup("window", AktorAtStop::CanBeCut)
        };
        let open = async |_| tokio::time::sleep(Duration::from_millis(150)).await;
        aktor_task(&app, setup, open, AktorToApp);
    }
    let quit = app.clone();
    tokio::spawn(async move { quit.close_with(tokio::signal::ctrl_c().await).await });
    tokio::task::yield_now().await;
    std::println!("ready");

    let app = &app;
    let closed = match shape {
        "main awaits a task" => app.close_with(load(app).await),
        "main awaits a job" => {
            let job = app.spawn(pending::<()>(), AktorAtStop::CanBeCut);
            app.close_with(job.await)
        }
        "main awaits aktor_blocking" => app.close_with(slow_load(app, AktorAtStop::CanBeCut).await),
        "main awaits a CantStop aktor_blocking" => {
            app.close_with(slow_load(app, AktorAtStop::CantStop).await)
        }
        "main calls a runner" => app.close_with(play(video(app).await).await),
        "main opens a runner" => {
            let slow = AktorNew {
                name: "slow".into(),
                kind: AktorKind::TokioThread,
                start: AktorStart::Ready(async || pending::<()>().await),
                end: (),
            };
            let setup = runner_setup(async |runner| runner.start(slow, ()).await);
            app.close_with(aktor_runner(app, setup).await)
        }
        "main awaits two" => {
            let (film, sound) = tokio::join!(load(app), load(app));
            let both = er_all!(FilmErr, [film.er::<FilmErr>(()), sound.er::<FilmErr>(())]);
            app.close_with(both)
        }

        "main reads latest() of a runner" => {
            let video = video(app).await;
            let (send, mut frames) = next_frame(&video).latest();
            send.send();
            let play = async {
                while let Some(frame) = frames.next().await {
                    frame?;
                }
                Ok::<(), AktorRunnerEnded>(())
            };
            app.close_with(play.await)
        }
        "main waits in aktor_open" => {
            let opening = aktor_open(|_opened: Box<dyn FnOnce(u32) + Send>| {
                let setup = task_setup("opens", AktorAtStop::CanBeCut);
                aktor_task(app, setup, async |_| pending::<()>().await, AktorReturn)
            });
            app.close_with(opening.await)
        }
        "main calls an actor that awaits it" => {
            let film = load(app);
            app.close_with(wait_for(app, film).await)
        }
        "a runner's start awaits it" => {
            let film = load(app);
            let start = async move |_: &AktorRunnerStarting| film.await;
            app.close_with(aktor_runner(app, runner_setup(start)).await)
        }
        "an actor's start awaits it" => {
            let film = load(app);
            let needs_film = AktorNew {
                name: "needs film".into(),
                kind: AktorKind::TokioThread,
                start: AktorStart::Try(async move || film.await),
                end: (),
            };
            let start = async move |runner: &AktorRunnerStarting| {
                runner.start(needs_film, ()).await.er::<FilmErr>(())
            };
            app.close_with(aktor_runner(app, runner_setup(start)).await)
        }

        "your error on a stop" => app.close_with(load(app).await.er::<FilmErr>(())),
        "your error on a printed stop" => {
            let printed = load(app).await.map_err(|(_, report)| report);
            app.close_with(printed.er::<FilmErr>(()))
        }
        "a stop with something saved on it" => {
            app.close_with(load(app).await.er::<FilmErr>(()).er_save("film", "batman"))
        }
        "a shared stop" => app.close_with(load(app).await.er::<FilmErr>(()).er_share()),
        "your std error with the stop as source" => {
            app.close_with(load(app).await.map_err(|(error, _)| Caused(error)))
        }
        "your std error with the report in it" => {
            let report = |(_, report)| Message(std::format!("couldn't load the film: {report}"));
            app.close_with(load(app).await.map_err(report))
        }
        "a boxed stop" => {
            let boxed = |error| Box::<dyn Error + Send + Sync>::from(error);
            app.close_with(play(video(app).await).await.map_err(boxed))
        }

        "disk full" => {
            drop(load(app).await);
            app.close_with(disk_full())
        }
        "your error with a stop saved on it" => {
            let (_, stopped) = load(app).await.unwrap_err();
            app.close_with(Err::<(), _>(
                er_new!(DiskFull).er_save("meanwhile", stopped),
            ))
        }
        "a runner's failed save" => {
            let video = video(app).await;
            let save = async {
                aktor_stopping().stopped().await;
                disk_full()
            };
            drop(video.spawn(save, AktorAtStop::MustFinish));
            drop(load(app).await);
            app.close_with(video.close_now().await)
        }
        "a runner's MustFinish that passed on a stop" => app.close_with(failed_close(app).await),
        "the same with your error on it" => {
            app.close_with(failed_close(app).await.er::<FilmErr>(()))
        }
        "the same in your message" => {
            let message = |(_, report)| Message(std::format!("the video didn't close: {report}"));
            app.close_with(failed_close(app).await.map_err(message))
        }
        "disk full beside a stop" => {
            let film = load(app).await;
            let both = er_all!(
                FilmErr,
                [film.er::<FilmErr>(()), disk_full().er::<FilmErr>(())]
            );
            app.close_with(both)
        }
        "another answer that failed" => {
            let save = async {
                aktor_stopping().stopped().await;
                disk_full()
            };
            let save = app.spawn(save, AktorAtStop::MustStart);
            app.close_with(save.await)
        }
        "your message says `it was stopped`" => {
            drop(load(app).await);
            app.close_with(Err::<(), _>(Message("it was stopped".into())))
        }
        "your message ends with our type's name" => {
            drop(load(app).await);
            app.close_with(Err::<(), _>(Message(
                "lost 3 files\nAktorRunnerEnded".into(),
            )))
        }
        "only the stop's name in your message" => {
            let name = |(error, _): (AktorWentError, _)| Message(std::format!("no film: {error}"));
            app.close_with(load(app).await.map_err(name))
        }

        background => {
            start_in_background(app, background).await;
            app.closed()
        }
    };
    drop(closed.await);
}

async fn start_in_background(app: &App, shape: &str) {
    use AktorAtStop::*;
    let film = load(app);

    match shape {
        "a task awaits a task" => task(app, CanBeCut, film),
        "a task awaits aktor_blocking" => task(app, CanBeCut, slow_load(app, CanBeCut)),
        "a job awaits a task" => drop(app.spawn(film, MustStart)),
        "a thread calls a runner" => {
            let video = video(app).await;
            let setup = AktorThreadSetup {
                name: "draw".into(),
                kind: AktorThreadKind::Std,
                stops: AktorStops::OnlyWithOwner,
                if_it_ends: AktorIfItEnds::OwnerGoesOn,
                at_stop: CanBeCut,
            };
            let draw = move |_| -> Result<(), AktorRunnerEnded> {
                loop {
                    aktor_block_on(next_frame(&video).into_future())?;
                }
            };
            aktor_thread(app, setup, draw, AktorToApp);
        }
        "a job has disk full" => {
            let save = async {
                drop(film.await);
                disk_full()
            };
            drop(app.spawn(save, MustStart));
        }
        "a task has disk full" => {
            let save = async |stop: AktorStopping| {
                stop.stopped().await;
                disk_full()
            };
            aktor_task(app, task_setup("save", CanBeCut), save, AktorToApp);
        }
        "an actor's end awaits a task" => {
            let last = AktorNew {
                name: "last".into(),
                kind: AktorKind::TokioThread,
                start: AktorStart::Ready(async || ()),
                end: async move |()| film.await,
            };
            let setup = runner_setup(async |runner| runner.start(last, ()).await);
            let setup = AktorRunnerSetup {
                start: setup.start,
                on_close: AktorOnClose::ToApp,
            };
            // Dropping the runner here would run `end` before the app quits.
            core::mem::forget(aktor_runner(app, setup).await.unwrap());
        }
        "an OwnerCloses task awaits a task" => {
            let setup = AktorTaskSetup {
                if_it_ends: AktorIfItEnds::OwnerCloses,
                ..task_setup("sync", CanBeCut)
            };
            aktor_task(app, setup, |_| film, AktorToApp);
        }
        "an OwnerFails task awaits a task" => {
            let setup = AktorTaskSetup {
                if_it_ends: AktorIfItEnds::OwnerFails,
                ..task_setup("server", CanBeCut)
            };
            aktor_task(app, setup, |_| film, AktorToApp);
        }
        "a MustFinish task awaits a task" => task(app, MustFinish, film),
        "a MustFinish task awaits aktor_blocking" => {
            task(app, MustFinish, slow_load(app, CanBeCut));
        }
        "a MustFinish job calls a runner" => {
            let video = video(app).await;
            drop(app.spawn(play(video), MustFinish));
        }
        "a MustFinish job has disk full" => {
            let save = async {
                aktor_stopping().stopped().await;
                disk_full()
            };
            drop(app.spawn(save, MustFinish));
        }
        shape => panic!("no shape called {shape}"),
    }
}

const RUNNER_SHAPES: &[(&str, Heard)] = &[
    ("a job in it passes on a stop", Nothing),
    ("a thread in it calls its actor", Nothing),
    ("a job in it has disk full", OnFailure),
    ("a job in it has disk full beside a stop", OnFailure),
    ("a MustFinish job in it passes on a stop", Fails),
    ("a job next door awaits its task", OnFailure),
    ("a task in the app awaits its task", OnFailure),
    ("a task in the app calls its actor", OnFailure),
    ("a task you stopped passes on a stop", Nothing),
];

#[tokio::test(flavor = "multi_thread")]
async fn runner_closes() {
    for (shape, heard) in RUNNER_SHAPES {
        for drops in [false, true] {
            let got = close_a_runner(shape, *heard, drops).await;
            assert_eq!(got, *heard, "{shape}, dropped {drops}");
        }
    }
}

async fn close_a_runner(shape: &str, expected: Heard, drops: bool) -> Heard {
    use AktorAtStop::*;

    let (tell, mut heard) = tokio::sync::mpsc::unbounded_channel();
    let setup = support::main_setup(Duration::from_secs(5), async |_| {});
    let app = aktor_main(AktorMainSetup {
        on_failure: Box::new(move |(_, report)| tell.send(report).unwrap()),
        ..setup
    })
    .await
    .unwrap();

    let (closing, closed) = tokio::sync::oneshot::channel();
    let setup = AktorRunnerSetup {
        start: async |runner: &AktorRunnerStarting| runner.start(thread_definition(0, 1), ()).await,
        on_close: AktorOnClose::Tell(Box::new(move |closed| drop(closing.send(closed)))),
    };
    let tab = aktor_runner(&app, setup).await.unwrap();
    let setup = runner_setup(async |runner| runner.start(thread_definition(0, 1), ()).await);
    let next_door = aktor_runner(&app, setup).await.unwrap();

    let film = load(&tab);
    let play = play_from_outside((*tab).clone());
    match shape {
        "a job in it passes on a stop" => drop(tab.spawn(film, MustStart)),
        "a thread in it calls its actor" => {
            let setup = support::thread_setup("draw", CanBeCut);
            let setup = AktorThreadAsyncSetup {
                if_it_ends: AktorIfItEnds::OwnerGoesOn,
                ..setup
            };
            aktor_thread_async(&tab, setup, |_| play, AktorToApp);
        }
        "a job in it has disk full" => {
            let save = async {
                drop(film.await);
                disk_full()
            };
            drop(tab.spawn(save, MustStart));
        }
        "a job in it has disk full beside a stop" => {
            let save = async {
                let film = film.await.er::<FilmErr>(());
                er_all!(FilmErr, [film, disk_full().er::<FilmErr>(())]).map(drop)
            };
            drop(tab.spawn(save, MustStart));
        }
        "a MustFinish job in it passes on a stop" => drop(tab.spawn(film, MustFinish)),
        "a job next door awaits its task" => drop(next_door.spawn(film, MustStart)),
        "a task in the app awaits its task" => {
            aktor_task(&app, task_setup("draw", CanBeCut), |_| film, AktorToApp);
        }
        "a task in the app calls its actor" => {
            aktor_task(&app, task_setup("draw", CanBeCut), |_| play, AktorToApp);
        }
        "a task you stopped passes on a stop" => {
            film.stop();
            film.finished().await;
            let setup = AktorTaskSetup {
                stops: AktorStops::WhenDropped,
                ..task_setup("draw", CanBeCut)
            };
            let (enter, entered) = tokio::sync::oneshot::channel();
            let draw = async move |stop: AktorStopping| {
                enter.send(()).unwrap();
                stop.stopped().await;
                film.await
            };
            let draw = aktor_task(&app, setup, draw, AktorToApp);
            entered.await.unwrap();

            let gone = draw.wait_until_closed();
            drop(draw);
            gone.await;
        }
        shape => panic!("no shape called {shape}"),
    }

    if drops {
        drop(tab);
    } else {
        drop(tab.close_now().await);
    }
    if closed.await.unwrap().is_err() {
        return Fails;
    }

    let limit = Duration::from_secs(5);
    if expected == OnFailure && tokio::time::timeout(limit, heard.recv()).await.is_ok() {
        return OnFailure;
    }
    app.close_now().await.unwrap();
    drop((next_door, app));
    match heard.recv().await {
        Some(_) => OnFailure,
        None => Nothing,
    }
}

#[cfg(feature = "local")]
const LOCAL_SHAPES: &[(&str, Heard)] = &[
    ("main has disk full", Fails),
    ("a job passes on a stop", Nothing),
    ("a job has disk full", OnFailure),
    ("a job has disk full beside a stop", OnFailure),
    ("a MustFinish job passes on a stop", Fails),
    ("a MustFinish job has disk full", Fails),
    ("an actor's end awaits a job", Nothing),
    ("an actor's end has disk full", Fails),
    ("main is late with a stop", Nothing),
    ("main is late with disk full", OnFailure),
    ("main is late with disk full beside a stop", OnFailure),
];

#[cfg(feature = "local")]
#[tokio::test]
async fn local_app() {
    let shapes = async {
        for (shape, heard) in LOCAL_SHAPES {
            assert_eq!(quit_local(shape).await, *heard, "{shape}");
        }
    };
    tokio::task::LocalSet::new().run_until(shapes).await;
}

#[cfg(feature = "local")]
async fn quit_local(shape: &str) -> Heard {
    use AktorAtStop::*;
    std::thread_local! {
        static HEARD: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
    }
    HEARD.set(false);

    type Ends = core::pin::Pin<Box<dyn Future<Output = Result<(), (AktorWentError, String)>>>>;
    let ends = std::rc::Rc::new(core::cell::Cell::new(None::<Ends>));
    let end = ends.clone();
    let jobs = AktorNew {
        name: "jobs".into(),
        kind: AktorKind::Local,
        start: AktorStart::Ready(async || ()),
        end: async move |()| match end.take() {
            Some(end) => end.await,
            None => Ok(()),
        },
    };
    let loads = AktorNew {
        name: "loads".into(),
        kind: AktorKind::Local,
        start: AktorStart::Ready(async || ()),
        end: (),
    };
    let app = aktor_main(AktorLocalMainSetup {
        failure_ids: aktor_failure_ids(),
        on_failure: |_| HEARD.set(true),
        clock: local::clock::Tokio,
        spawn: |driver| drop(tokio::task::spawn_local(driver)),
        start: async |app| {
            let jobs = app.start(jobs, ()).await;
            AktorDone((jobs, app.start(loads, ()).await))
        },
        on_close: |_| {},
        grace: AktorLimit::For(Duration::from_secs(5)),
    })
    .await
    .unwrap();

    let film = app.1.spawn(pending::<()>(), CanBeCut);
    let own = async {
        aktor_stopping().stopped().await;
        disk_full()
    };
    let both = |stopped: Result<(), (AktorWentError, String)>| {
        er_all!(
            FilmErr,
            [stopped.er::<FilmErr>(()), disk_full().er::<FilmErr>(())]
        )
        .map(drop)
    };

    let mut fails = false;
    match shape {
        "main has disk full" => {
            drop(app.close_now());
            fails = app.close_with(disk_full()).await.is_err();
        }
        "a job passes on a stop" => drop(app.0.spawn(film, MustStart)),
        "a job has disk full" => drop(app.0.spawn(own, MustStart)),
        "a job has disk full beside a stop" => {
            drop(app.0.spawn(async move { both(film.await) }, MustStart));
        }
        "a MustFinish job passes on a stop" => drop(app.0.spawn(film, MustFinish)),
        "a MustFinish job has disk full" => drop(app.0.spawn(own, MustFinish)),
        "an actor's end awaits a job" => ends.set(Some(Box::pin(film))),
        "an actor's end has disk full" => ends.set(Some(Box::pin(async {
            Err((AktorWentError::Crashed, "disk full".into()))
        }))),
        "main is late with a stop" => {
            app.close_now().await.unwrap();
            drop(app.close_with(film.await).await);
        }
        "main is late with disk full" => {
            app.close_now().await.unwrap();
            drop(app.close_with(disk_full()).await);
        }
        "main is late with disk full beside a stop" => {
            app.close_now().await.unwrap();
            drop(app.close_with(both(film.await)).await);
        }
        shape => panic!("no shape called {shape}"),
    }

    fails |= app.close_now().await.is_err();
    match (fails, HEARD.get()) {
        (true, false) => Fails,
        (false, true) => OnFailure,
        (false, false) => Nothing,
        (true, true) => panic!("{shape} was heard twice"),
    }
}

#[derive(Debug)]
enum Crash {
    WindowFails,
    WindowMustNotEnd,
    MainGivesUp,
}

#[tokio::test]
async fn nobody_asked_for_a_crash() {
    for (crash, why) in [
        (Crash::WindowFails, Some("DiskFull")),
        (Crash::WindowMustNotEnd, Some("nobody had stopped it")),
        (Crash::MainGivesUp, None),
    ] {
        let (tell, mut heard) = tokio::sync::mpsc::unbounded_channel();
        let setup = support::main_setup(Duration::from_secs(5), async |app| {
            app.start(thread_definition(0, 1), ()).await
        });
        let app = aktor_main(AktorMainSetup {
            on_failure: Box::new(move |(_, report)| tell.send(report).unwrap()),
            ..setup
        })
        .await
        .unwrap();
        let video = video(&app).await;
        drop(app.spawn(load(&app), AktorAtStop::MustStart));
        drop(video.spawn(load(&video), AktorAtStop::MustStart));

        let window = |if_it_ends| AktorTaskSetup {
            if_it_ends,
            ..task_setup("window", AktorAtStop::CanBeCut)
        };
        match crash {
            Crash::WindowFails => {
                let window = window(AktorIfItEnds::OwnerCloses);
                aktor_task(&app, window, async |_| disk_full(), AktorToApp);
            }
            Crash::WindowMustNotEnd => {
                let window = window(AktorIfItEnds::OwnerFails);
                aktor_task(&app, window, async |_| (), AktorToApp);
            }
            Crash::MainGivesUp => {
                let film = load(&app);
                film.stop();
                drop(app.close_with(film.await));
            }
        }

        let mut reports = std::vec![app.closed().await.unwrap_err().1];
        drop((video, app));
        while let Some(report) = heard.recv().await {
            reports.push(report);
        }

        assert_eq!(reports.len(), 3, "{crash:?} {reports:#?}");
        if let Some(why) = why {
            let told = reports.iter().filter(|report| report.contains(why));
            assert_eq!(told.count(), 1, "{reports:#?}");
        }
    }
}

#[test]
fn another_app_says_whose() {
    if std::env::var_os("AKTOR_TEST_CASE").is_none() {
        return support::run_test("another_app_says_whose", "own process");
    }

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (tell, mut heard) = tokio::sync::mpsc::unbounded_channel();
        let first = aktor_main(support::main_setup(Duration::from_secs(5), async |app| {
            app.start(thread_definition(0, 1), ()).await
        }));
        let (first, line) = (first.await.unwrap(), line!() - 3);
        let setup = support::main_setup(Duration::from_secs(5), async |_| {});
        let _second = aktor_main(AktorMainSetup {
            on_failure: Box::new(move |(_, report)| tell.send(report).unwrap()),
            ..setup
        })
        .await
        .unwrap();

        let film = first.spawn(async { disk_full() }, AktorAtStop::CanBeCut);
        let sound = aktor_blocking(&first, "sound", AktorAtStop::CanBeCut, disk_full);
        film.finished().await;
        sound.finished().await;
        first.close_now().await.unwrap();
        drop(first);

        let from = std::format!("tests/quit.rs:{line}:");
        drop(film);
        let report = heard.recv().await.unwrap();
        assert!(report.contains(&from), "{report}");
        drop(sound);
        let report = heard.recv().await.unwrap();
        assert!(report.contains(&from), "{report}");
    });
}
