use super::{
    running::{Running, handed_on},
    *,
};
#[cfg(aktor_browser_threads)]
use crate::threads::Place;
use crate::{
    AktorInstant, AktorKillSwitch, AktorWentError,
    group::shutdown::timer_at,
    lock::{self, lock},
    panic::lines,
    report::Verdict,
    setup::{AktorUserError, GroupCreation, group::SharedSend},
    start_context::Application,
    types::output::AktorDoneTakesNoResult,
    work::Fate,
};
use core::{
    future::Future,
    panic::Location,
    pin::Pin,
    task::{Context, Poll, ready},
};
use std::rc::Rc;

/// Plain code with a thread for itself, like a decoder or a render loop. Code that never waits asks the `stop` it gets,
/// a wait on a bell or a slot hears it by itself.
///
/// `end` runs exactly once, on the body's thread when everything the body held is dropped. Without a thread or in a
/// closed app it runs in here, before you have the handle, so don't hold a lock that it takes. When the body still
/// hangs after the grace, `end` runs beside it and gets [`AktorWent::StillRunning`].
///
/// A panic in the body is caught and comes as [`AktorWent::Crashed`].
#[cfg(aktor_threads)]
#[track_caller]
pub fn aktor_thread<Out, Form, Left>(
    owner: &(impl AktorOwner + ?Sized),
    setup: AktorThreadSetup,
    body: impl FnOnce(AktorStopping) -> Out + Send + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) -> AktorWorkHandle<Left>
where
    Out: AktorWorkOutput<Form, Value: Send + 'static, Err: Send + 'static>,
    Left: Send + 'static,
{
    let AktorThreadSetup {
        name,
        kind,
        life,
        at_stop,
    } = setup;
    let execution = match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorThreadKind::Std => AktorExecution::StdThread,
        #[cfg(target_family = "wasm")]
        AktorThreadKind::Browser => AktorExecution::BrowserThread,
    };
    let thread = begin(owner.owner(), name, execution, life, at_stop);

    let inside = thread.work.clone();
    let body = Box::new(move || returned(body(AktorStopping::of(inside))));
    thread.open(end, |running| match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorThreadKind::Std => native::thread(running, body),
        #[cfg(target_family = "wasm")]
        AktorThreadKind::Browser => threads::thread(running, body),
    })
}

/// Async code with a thread for itself. Its future doesn't have to be `Send`, so it can hold an `Rc` or JS objects.
///
/// After a stop the body gets one more poll, there its bells and slots say it, and then it's dropped at its next await.
///
/// `end` runs exactly once, on the body's thread when everything the body held is dropped. Only a `spawn_blocking` from
/// the body can still run then. `close_now()` waits for that one with `Tokio`, with `TokioOn` it's your runtime's.
///
/// Without a thread or in a closed app `end` runs in here, before you have the handle, so don't hold a lock that it
/// takes. When the body still hangs after the grace, `end` runs beside it and gets [`AktorWent::StillRunning`].
///
/// A panic in the body is caught and comes as [`AktorWent::Crashed`].
#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[track_caller]
pub fn aktor_thread_async<Fut, Out, Form, Left>(
    owner: &(impl AktorOwner + ?Sized),
    setup: AktorThreadAsyncSetup,
    body: impl FnOnce(AktorStopping) -> Fut + Send + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) -> AktorWorkHandle<Left>
where
    Fut: Future<Output = Out> + 'static,
    Out: AktorWorkOutput<Form, Value: Send + 'static, Err: Send + 'static>,
    Left: Send + 'static,
{
    let AktorThreadAsyncSetup {
        name,
        kind,
        life,
        at_stop,
    } = setup;
    let execution = match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorThreadAsyncKind::Tokio | AktorThreadAsyncKind::TokioOn(_) => {
            AktorExecution::TokioThread
        }
        #[cfg(target_family = "wasm")]
        AktorThreadAsyncKind::Browser => AktorExecution::BrowserThread,
    };
    let thread = begin(owner.owner(), name, execution, life, at_stop);

    let body = local_body(thread.work.clone(), body);
    thread.open(end, |running| match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorThreadAsyncKind::Tokio => native::thread_async(running, None, body),
        #[cfg(not(target_family = "wasm"))]
        AktorThreadAsyncKind::TokioOn(runtime) => {
            native::thread_async(running, Some(runtime), body)
        }
        #[cfg(target_family = "wasm")]
        AktorThreadAsyncKind::Browser => threads::thread_async(running, Place::Own, body),
    })
}

/// Async code that shares its threads with others, for sockets and everything else that mostly waits. Code that takes
/// long holds up the others on its thread.
///
/// After a stop the body gets one more poll, there its bells and slots say it, and then it's dropped at its next await.
///
/// `end` runs exactly once, when everything the body held is dropped. Only a `spawn_blocking` from the body can still
/// run then, and nobody here waits for that one.
///
/// Without a runtime or in a closed app `end` can run in here, before you have the handle, so don't hold a lock that it
/// takes. When the body still hangs after the grace, `end` runs beside it and gets [`AktorWent::StillRunning`].
///
/// A panic in the body is caught and comes as [`AktorWent::Crashed`].
#[cfg(any(aktor_tokio, aktor_browser_threads))]
#[track_caller]
pub fn aktor_task<Fut, Out, Form, Left>(
    owner: &(impl AktorOwner + ?Sized),
    setup: AktorTaskSetup,
    body: impl FnOnce(AktorStopping) -> Fut + Send + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) -> AktorWorkHandle<Left>
where
    Fut: Future<Output = Out> + SharedSend + 'static,
    Out: AktorWorkOutput<Form, Value: Send + 'static, Err: Send + 'static>,
    Left: Send + 'static,
{
    let AktorTaskSetup {
        name,
        kind,
        life,
        at_stop,
    } = setup;
    let execution = match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorTaskKind::Tokio(_) => AktorExecution::TokioTask,
        #[cfg(target_family = "wasm")]
        AktorTaskKind::BrowserShared { .. } => AktorExecution::BrowserShared,
    };
    let task = begin(owner.owner(), name, execution, life, at_stop);

    let inside = task.work.clone();
    task.open(end, |running| match kind {
        #[cfg(not(target_family = "wasm"))]
        AktorTaskKind::Tokio(runtime) => {
            let body = async move { returned(body(AktorStopping::of(inside)).await) };
            native::task(running, runtime, Box::pin(body))
        }
        #[cfg(target_family = "wasm")]
        AktorTaskKind::BrowserShared { workers } => {
            threads::thread_async(running, Place::Shared(workers), local_body(inside, body))
        }
    })
}

#[cfg(any(aktor_tokio, aktor_browser_threads))]
fn local_body<Fut, Out, Form>(
    work: Arc<Work>,
    body: impl FnOnce(AktorStopping) -> Fut + Send + 'static,
) -> AsyncBody
where
    Fut: Future<Output = Out> + 'static,
    Out: AktorWorkOutput<Form, Value: Send + 'static, Err: Send + 'static>,
{
    Box::new(move || Box::pin(async move { returned(body(AktorStopping::of(work)).await) }))
}

/// Async code on the thread you're on, for JS objects that can't leave it.
///
/// `end` runs exactly once, on this thread. When the worker you're on crashes it runs on the page, and when the page
/// itself is gone nobody runs it. In a closed app it runs in here, before you have the handle, so don't hold a lock
/// that it takes.
///
/// A panic in the body is caught and comes as [`AktorWent::Crashed`].
#[cfg(aktor_browser_local)]
#[track_caller]
pub fn aktor_task_local<Fut, Out, Form, Left>(
    owner: &(impl AktorOwner + ?Sized),
    setup: AktorTaskLocalSetup,
    body: impl FnOnce(AktorStopping) -> Fut + 'static,
    end: impl FnOnce(AktorWent<Out::Value, Out::Err>) -> Left + Send + 'static,
) -> AktorWorkHandle<Left>
where
    Fut: Future<Output = Out> + 'static,
    Out: AktorWorkOutput<Form, Value: 'static, Err: 'static>,
    Left: Send + 'static,
{
    let AktorTaskLocalSetup {
        name,
        kind: AktorTaskLocalKind::Browser,
        life,
        at_stop,
    } = setup;
    let task = begin(
        owner.owner(),
        name,
        AktorExecution::BrowserLocal,
        life,
        at_stop,
    );

    let stop = AktorStopping::of(task.work.clone());
    let body = async move { returned(body(stop).await) };
    task.open(end, |running| browser::task(running, Box::pin(body)))
}

fn returned<Out, Form>(out: Out) -> Returned
where
    Out: AktorWorkOutput<Form, Value: SharedSend + 'static, Err: SharedSend + 'static>,
{
    match out.into_went() {
        Ok(value) => Ok(Box::new(value)),
        Err((error, report)) => Err((Box::new(error), report)),
    }
}

struct Begun {
    kill: AktorKillSwitch,
    work: Arc<Work>,
}

#[track_caller]
fn begin(
    owner: AktorKillSwitch,
    name: String,
    kind: AktorExecution,
    life: AktorLife,
    at_stop: AktorAtStop,
) -> Begun {
    let kill = owner.new_member();
    match life {
        AktorLife::EndsOwner | AktorLife::OwnerNeedsIt => kill.record_unstarted(&name, kind),
        AktorLife::UntilDropped | AktorLife::UntilDone => {}
    }

    Begun {
        work: Work::new(name, kind, life, at_stop, Location::caller(), &kill),
        kill,
    }
}
impl Begun {
    fn open<T: 'static, E: 'static, Left: Send + 'static>(
        self,
        end: impl FnOnce(AktorWent<T, E>) -> Left + Send + 'static,
        launcher: impl FnOnce(Running) -> Launcher,
    ) -> AktorWorkHandle<Left> {
        let Self { kill, work } = self;
        let answer = Arc::new(Answer {
            work: work.clone(),
            given: lock::new(Given {
                left: None,
                quit: false,
            }),
            told: StopFlag::default(),
        });
        let handle = AktorWorkHandle {
            answer: answer.clone(),
        };

        let hands_on = handed_on::<Left>();
        let ends = Box::new({
            let answer = answer.clone();
            move |went: AktorWent<Value, Value>| {
                let left = end(went.typed());
                lock(&answer.given).left = Some(left);
            }
        });

        // Before the attach. When this thread dies right after that, the page has to know the work already.
        let launch = launcher(Running::new(work.clone(), answer, ends, hands_on));

        if !kill.attach_work(&work) {
            work.never_runs(Fate::TooLate);
        }
        #[cfg(aktor_browser_threads)]
        match work.life {
            AktorLife::UntilDropped => crate::threads::started_here(&work),
            AktorLife::UntilDone | AktorLife::EndsOwner | AktorLife::OwnerNeedsIt => {}
        }

        launch();
        handle
    }
}

impl<T: Application> AktorOwner for T {
    fn owner(&self) -> AktorKillSwitch {
        self.application(GroupCreation)
    }
}
impl<T: AktorOwner + ?Sized> AktorOwner for Arc<T> {
    fn owner(&self) -> AktorKillSwitch {
        (**self).owner()
    }
}
impl<T: AktorOwner + ?Sized> AktorOwner for Rc<T> {
    fn owner(&self) -> AktorKillSwitch {
        (**self).owner()
    }
}

#[diagnostic::do_not_recommend]
impl AktorWorkOutput<()> for () {
    type Value = ();
    type Err = Infallible;

    fn into_went(self) -> Result<(), (Infallible, String)> {
        Ok(())
    }
}
#[diagnostic::do_not_recommend]
impl AktorWorkOutput<()> for Infallible {
    type Value = ();
    type Err = Infallible;

    fn into_went(self) -> Result<(), (Infallible, String)> {
        match self {}
    }
}
#[diagnostic::do_not_recommend]
impl<T: AktorDoneTakesNoResult<Kind>, Kind> AktorWorkOutput<(Kind,)> for crate::AktorDone<T> {
    type Value = T;
    type Err = Infallible;

    fn into_went(self) -> Result<T, (Infallible, String)> {
        Ok(self.0)
    }
}
impl<T, Form, X: AktorUserError<Form>> AktorWorkOutput<Form> for Result<T, X> {
    type Value = T;
    type Err = X::Err;

    fn into_went(self) -> Result<T, (X::Err, String)> {
        AktorUserError::user_split(self)
    }
}

impl<T, E> AktorWent<T, E> {
    /// The report, when something went wrong. A `CantStop` that's still in its read at the close has one too, match on
    /// [`StillRunning`](Self::StillRunning) for that.
    pub fn report(&self) -> Option<&str> {
        match self {
            Self::Failed(_, report)
            | Self::NeverRan(report)
            | Self::Crashed(report)
            | Self::StillRunning(report) => Some(report),
            Self::Done(_) | Self::Stopped => None,
        }
    }

    /// For when you only want a `?`. You get `None` when it was stopped, and the `String` is the whole report.
    ///
    /// A `CantStop` that's still in its read at the close is an `Err` here too, match on
    /// [`StillRunning`](Self::StillRunning) for that.
    pub fn into_result(self) -> Result<Option<T>, (AktorWentError<E>, String)> {
        let (error, report) = match self {
            Self::Done(value) => return Ok(Some(value)),
            Self::Stopped => return Ok(None),
            Self::Failed(error, report) => (AktorWentError::Failed(error), report),
            Self::NeverRan(report) => (AktorWentError::NeverRan, report),
            Self::Crashed(report) => (AktorWentError::Crashed, report),
            Self::StillRunning(report) => (AktorWentError::StillRunning, report),
        };
        Err((error, report))
    }

    pub fn map<U>(self, done: impl FnOnce(T) -> U) -> AktorWent<U, E> {
        match self {
            Self::Done(value) => AktorWent::Done(done(value)),
            Self::Failed(error, report) => AktorWent::Failed(error, report),
            Self::Stopped => AktorWent::Stopped,
            Self::NeverRan(report) => AktorWent::NeverRan(report),
            Self::Crashed(report) => AktorWent::Crashed(report),
            Self::StillRunning(report) => AktorWent::StillRunning(report),
        }
    }
}

impl AktorWent<Value, Value> {
    fn typed<T: 'static, E: 'static>(self) -> AktorWent<T, E> {
        match self {
            Self::Done(value) => AktorWent::Done(typed(value)),
            Self::Failed(error, report) => AktorWent::Failed(typed(error), report),
            Self::Stopped => AktorWent::Stopped,
            Self::NeverRan(report) => AktorWent::NeverRan(report),
            Self::Crashed(report) => AktorWent::Crashed(report),
            Self::StillRunning(report) => AktorWent::StillRunning(report),
        }
    }
}

fn typed<T: 'static>(value: Value) -> T {
    match value.downcast() {
        Ok(value) => *value,
        Err(_) => crate::message::consumed(),
    }
}

impl<Left> AktorWorkHandle<Left> {
    /// Nothing of it runs anymore, or its app or runner gave up on it. It doesn't tell you if a device opened, send
    /// that from the body with a oneshot.
    pub fn is_finished(&self) -> bool {
        self.answer.work.is_over()
    }

    /// Stops it, also when you don't await this. It comes back when every thread of it is joined or after the grace,
    /// and says which one it was. For a `CantStop` it comes back right away.
    pub fn close_now(&self) -> AktorWorkClosed {
        self.answer.work.ask();

        self.closed(Patience::UntilGrace(None))
    }

    /// Waits as long as it takes and doesn't stop it. When its app or runner closes without it, this comes back too.
    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<Left> {
        let closed = self.closed(Patience::Endless);
        async move {
            let _ = closed.await;
        }
    }

    fn closed(&self, patience: Patience) -> AktorWorkClosed {
        AktorWorkClosed {
            work: self.answer.work.clone(),
            waiting: None,
            patience,
        }
    }

    /// What `end` returned. It lives on without the handle, so with `UntilDropped` you can drop that to stop it and
    /// still hear how it went.
    ///
    /// There's only one, so asking again panics unless you dropped the first one before it was done.
    #[must_use = "you only get it when you await it"]
    #[track_caller]
    pub fn result(&self) -> AktorWorkReply<Left> {
        if !self.answer.work.claim_result() {
            panic!("what its `end` returned was already taken by an earlier result()");
        }

        AktorWorkReply {
            answer: Some(self.answer.clone()),
            closed: self.closed(Patience::Endless),
            told: None,
        }
    }
}
impl<Left> Drop for AktorWorkHandle<Left> {
    fn drop(&mut self) {
        let work = &self.answer.work;
        match work.life {
            // When the body is done we leave its `stop` alone, it can have given that to somebody who still goes on.
            AktorLife::UntilDropped if !work.is_done() => work.ask(),
            AktorLife::UntilDropped
            | AktorLife::UntilDone
            | AktorLife::EndsOwner
            | AktorLife::OwnerNeedsIt => {}
        }
    }
}

impl Future for AktorWorkClosed {
    type Output = AktorGone;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<AktorGone> {
        let this = &mut *self;

        if this.work.over.listen(&mut this.waiting, cx).is_ready() {
            return Poll::Ready(if this.work.is_gone() {
                AktorGone::Yes
            } else {
                AktorGone::StillRunning
            });
        }

        match &mut this.patience {
            Patience::Endless => Poll::Pending,
            Patience::UntilGrace(timer) => loop {
                let waiting =
                    timer.get_or_insert_with(|| Exclusive::new(timer_at(this.work.out_by())));
                ready!(Pin::new(waiting).poll(cx));

                if this.work.out_by() <= AktorInstant::now() {
                    return Poll::Ready(AktorGone::StillRunning);
                }
                *timer = None;
            },
        }
    }
}
impl Drop for AktorWorkClosed {
    fn drop(&mut self) {
        self.work.over.forget(self.waiting);
    }
}

impl<Left> Future for AktorWorkReply<Left> {
    type Output = Left;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Left> {
        let this = &mut *self;
        let Some(answer) = &this.answer else {
            crate::message::consumed();
        };
        // When the app gives up on it, it can be over before `end` is through, so wait for both.
        let _ = ready!(Pin::new(&mut this.closed).poll(cx));
        ready!(answer.told.listen(&mut this.told, cx));

        let (left, quit) = {
            let mut given = lock(&answer.given);
            (given.left.take(), given.quit)
        };
        drop(answer.work.take_unheard());
        if quit {
            crate::turn::Turn::mark_quit();
        }
        let Some(left) = left else {
            broken_end(&answer.work.said());
        };

        this.answer = None;
        Poll::Ready(left)
    }
}
impl<Left> Drop for AktorWorkReply<Left> {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            answer.told.forget(self.told);
            answer.work.release_result();
        }
    }
}

#[cold]
fn broken_end(report: &str) -> ! {
    let message = format!("its `end` panicked, so there's no result\n{report}");

    #[cfg(aktor_browser_threads)]
    crate::js::refuse(&message);
    #[cfg(not(aktor_browser_threads))]
    panic!("{message}")
}

impl<Left: Send> Answers for Answer<Left> {
    fn quits(&self, quit: bool) {
        lock(&self.given).quit = quit;
    }

    fn told(&self) -> &StopFlag<SendCallback> {
        &self.told
    }
}
impl<Left> Drop for Answer<Left> {
    fn drop(&mut self) {
        let left = lock(&self.given).left.take();
        if let Some(told) = self.work.take_unheard() {
            self.work.tells_app(told);
        }
        discard_of(&self.work, left);
    }
}

pub fn discard_of<T>(work: &Work, value: T) {
    if let Err(panics) = crate::panic::drop_error(value) {
        work.tells_app(work.told((Verdict::panicked(&panics), lines(&panics))));
    }
}

shows! {
    [Left] AktorWorkHandle<Left> (handle => name: handle.answer.work.name);
    [Left] AktorWorkReply<Left> (reply => name: reply.closed.work.name);
    [] AktorWorkClosed (closed => name: closed.work.name);
}
