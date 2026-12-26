use super::{running::handed_on, *};
use crate::{
    AktorAt, AktorFailureSource, AktorHow,
    lock::{self, lock},
    panic::{catch, caught, lines, panic_report},
    report::{Verdict, said, tell_open},
    work::Trouble,
};
use core::panic::Location;
use er::*;

#[cfg(target_family = "wasm")]
const KIND: AktorExecution = AktorExecution::BrowserThread;
#[cfg(not(target_family = "wasm"))]
const KIND: AktorExecution = AktorExecution::StdThread;

/// A thread nobody holds and nobody waits for, like for cleaning up. It's cut when the program ends.
///
/// What has to get done, or crashes when `main` returns before it, goes in an app or in an
/// [`aktor_own_runner`](crate::aktor_own_runner) with `Wait`.
///
/// `end` runs once on its thread, when everything the body held is dropped. Without a thread it runs in here with
/// [`AktorWent::NeverRan`], so don't hold a lock that it takes. With `|went| went` the first app that's open hears what
/// broke, and without one it's on stderr.
#[track_caller]
pub fn aktor_beside<Out, Form, Left>(
    name: &str,
    body: impl FnOnce() -> Out + Send + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) where
    Out: AktorWorkOutput<Form, Value: 'static, Err: 'static>,
    Left: 'static,
{
    let beside = Beside {
        name: name.into(),
        caller: Location::caller(),
    };
    start(beside, move || body().into_went(), Box::new(end));
}

type Ran<T, E> = (AktorWent<T, E>, Option<Verdict>);

type End<T, E, Left> = Box<dyn FnOnce(AktorWent<T, E>) -> Left + Send>;

#[derive(Clone)]
struct Beside {
    name: String,
    caller: &'static Location<'static>,
}
impl Beside {
    fn source(&self, phase: AktorAt) -> AktorFailureSource<()> {
        AktorFailureSource::work(self.name.clone(), KIND, phase)
    }

    fn said(&self, trouble: Trouble) -> (Verdict, String) {
        said(&trouble.er_at(self.caller))
    }

    fn tells(&self, said: (Verdict, String)) {
        let line = Some(self.caller);
        tell_open(self.name.clone(), crate::AktorWhat::Thread, line, said);
    }

    fn ran<T, E>(&self, body: impl FnOnce() -> Result<T, (E, String)>) -> Ran<T, E> {
        let source = self.source(AktorAt::Body);
        match catch(body) {
            Ok(Ok(value)) => (AktorWent::Done(value), None),
            Ok(Err((error, report))) => {
                let (_, said) = self.said(source.er_save("it returned", report));
                (
                    AktorWent::Failed(error, said),
                    Some(AktorHow::Failed.into()),
                )
            }
            Err(payload) => {
                let (verdict, said) = self.said(er_new!(source, panic_report(payload)));
                (AktorWent::Crashed(said), Some(verdict))
            }
        }
    }

    fn ends<T, E, Left>(&self, end: End<T, E, Left>, (went, verdict): Ran<T, E>) {
        let unheard = went.report().filter(|_| handed_on::<Left>());
        if let (Some(report), Some(verdict)) = (unheard, verdict) {
            self.tells((verdict, report.to_owned()));
        }

        if let Err(panics) = caught(|| discard(end(went))) {
            let said = self.said(er_new!(self.source(AktorAt::End), panics));
            self.tells(said);
        }
    }
}

#[cfg(not(target_family = "wasm"))]
#[derive(Er)]
struct StartBesideErr;
#[cfg(not(target_family = "wasm"))]
fn start<T: 'static, E: 'static, Left: 'static>(
    beside: Beside,
    body: impl FnOnce() -> Result<T, (E, String)> + Send + 'static,
    end: End<T, E, Left>,
) {
    use crate::slot::native::Parker;

    // A thread that doesn't start drops its closure, and `end` still has to say why.
    let parked = Arc::new(lock::new(Some((body, end))));
    let there = parked.clone();
    let on_it = beside.clone();
    let run = move || {
        let taken = lock(&there).take();
        let Some((body, end)) = taken else {
            return;
        };

        let went = match Parker::prepare().er::<StartBesideErr>(()) {
            Ok(()) => on_it.ran(body),
            Err(error) => on_it.never_ran(body, error),
        };
        on_it.ends(end, went);
    };

    let started = std::thread::Builder::new()
        .name(beside.name.replace('\0', "\u{fffd}"))
        .spawn(run)
        .er::<StartBesideErr>(());
    let Err(error) = started else {
        return;
    };
    let left = lock(&parked).take();
    if let Some((body, end)) = left {
        let went = beside.never_ran(body, error);
        beside.ends(end, went);
    }
}

#[cfg(not(target_family = "wasm"))]
impl Beside {
    fn never_ran<T, E>(&self, body: impl Sized, error: ErTree<StartBesideErr>) -> Ran<T, E> {
        discard(body);
        let trouble = er_new!(self.source(AktorAt::Start), error);
        let (verdict, said) = self.said(trouble);
        (AktorWent::NeverRan(said), Some(verdict))
    }
}

#[cfg(target_family = "wasm")]
fn start<T: 'static, E: 'static, Left: 'static>(
    beside: Beside,
    body: impl FnOnce() -> Result<T, (E, String)> + Send + 'static,
    end: End<T, E, Left>,
) {
    use super::threads::ThreadErr;
    use crate::threads::{Asked, Blocking, Finish, Job, LeftThere, Lost, Parts, Place};

    // When its worker traps, the page still has this one to run `end`.
    let end = Arc::new(lock::new(Some(end)));
    let on_page = end.clone();
    let on_it = beside.clone();
    let name = beside.name.clone();

    let run = move || {
        let went = {
            let _blocking = Blocking::here();
            on_it.ran(body)
        };

        let finish: Finish = Box::new(move |free| {
            let end = lock(&end).take();
            if let Some(end) = end {
                on_it.ends(end, went);
            }
            // This is no failure. `Broken` lets the worker go, because nobody has another body for it.
            free(LeftThere::Broken);
        });
        finish
    };
    let lost = move |lost, body: Option<_>| {
        discard(body);
        let ran = match &lost {
            Lost::Trapped(_) => true,
            Lost::Unstarted | Lost::NoWorker(_) => false,
        };
        let phase = match ran {
            true => AktorAt::Body,
            false => AktorAt::Start,
        };
        let source = beside.source(phase);
        let trouble = match lost {
            Lost::Unstarted => er_new!(source, "the browser thread that started it crashed"),
            Lost::NoWorker(error) => er_new!(source, ThreadErr::NoWorker(error)),
            Lost::Trapped(error) => er_new!(source, ThreadErr::Trapped(error)),
        };
        let (verdict, said) = beside.said(trouble);

        let end = lock(&on_page).take();
        if let Some(end) = end {
            let went = match ran {
                true => AktorWent::Crashed(said),
                false => AktorWent::NeverRan(said),
            };
            beside.ends(end, (went, Some(verdict)));
        }
    };

    let parts = Parts {
        run: Box::new(move || Box::pin(async move { run() })),
        lost: Box::new(lost),
    };
    Asked::new(Arc::new(Job {
        name,
        app: None,
        work: None,
        place: Place::Own,
        given: false.into(),
        parts: lock::new(Some(parts)),
    }))
    .launch();
}

fn discard<T>(value: T) {
    if let Err(panics) = crate::panic::drop_error(value) {
        let what = crate::AktorWhat::Thread;
        let said = (Verdict::panicked(&panics), lines(&panics));
        tell_open(String::new(), what, None, said);
    }
}
