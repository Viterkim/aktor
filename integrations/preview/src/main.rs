mod exports;
mod preview;
mod setup;
mod window;

use aktor::*;
use er::*;
use exports::{export, exporter};
use preview::preview;
use std::time::Duration;
use window::Window;

fn main() {
    setup::run(start());
}

async fn start() {
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| setup::show_error(&report)),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                setup::show_error(&report)
            }
        }),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: setup::PROCESS,
    });

    drop(aktor_run(app, run).await);
}

fn open_window(app: &AktorApp) -> Window {
    let (typed, text) = aktor_latest();
    let (pictures, newest) = aktor_latest();

    let worker = aktor_thread(
        app,
        AktorThreadSetup {
            name: "preview".into(),
            kind: setup::THREAD,
            stops: AktorStops::WhenDropped,
            if_it_ends: AktorIfItEnds::OwnerGoesOn,
            at_stop: AktorAtStop::CanBeCut,
        },
        move |_| preview(text, pictures),
        AktorToApp,
    );

    Window {
        typed,
        newest,
        shown: None,
        worker,
    }
}

#[derive(Er)]
struct RunErr;
async fn run(app: &AktorApp) -> ErResult<(), RunErr> {
    let exporting = aktor_start(app, exporter()).await.er(())?;

    let mut window = open_window(app);
    window.on_text("kat");
    window.on_text("katten");

    while !window.shows("katten") {
        window.on_frame();
        if window.worker.is_finished() {
            er_bail!(RunErr, "preview stopped before the picture arrived");
        }

        setup::next_frame().await;
    }

    let file = export(&exporting, "katten".into()).await;
    println!("{} ({} pixels)", file.name, file.pixels.len());

    let tab = aktor_runner(AktorRunnerSetup::InApp {
        app,
        on_close: AktorOnClose::ToApp,
    });
    let tab = aktor_start(tab, exporter()).await.er(())?;
    let file = export(&tab, "bingo".into()).await.er(())?;
    println!("{} ({} pixels)", file.name, file.pixels.len());

    drop(window);
    Ok(())
}
