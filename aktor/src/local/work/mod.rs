mod answer;
mod driver;
mod stop;

use super::{
    AktorGroup, Event,
    clock::{self, AktorGroupClock},
    event,
    group::{capture, contain},
    signal::LocalStop,
};
#[cfg(feature = "std")]
use crate::AktorStopping;
use crate::{
    AktorApp, AktorAt, AktorAtStop, AktorExecution, AktorFailure, AktorFailureInput,
    AktorFailureSource, AktorGone, AktorHow, AktorIfItEnds, AktorOutput, AktorReturn, AktorRunning,
    AktorStops, AktorTaskSetup, AktorToApp, AktorWent, AktorWentError, AktorWhat,
    message::{LocalFuture, consumed},
    report::{self, DidntFinish},
    setup::task_setup::{StartTask, TaskResult, kind},
    types::{
        JobRules,
        output::{ReturnedErr, returned},
    },
    waker::StoredWaker,
};
use alloc::{boxed::Box, rc::Rc, string::String, vec::Vec};
use core::{
    cell::{Cell, OnceCell, RefCell},
    convert::Infallible,
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use er::*;
#[cfg(not(feature = "std"))]
pub use stop::{AktorStopGuard, AktorStopping};
pub(crate) use stop::{poll_cut, stopping};

pub trait AktorOwner {
    type Clock: AktorGroupClock;

    #[doc(hidden)]
    fn owner(&self) -> &AktorGroup<Self::Clock>;
}
impl<T, Clock: AktorGroupClock> AktorOwner for AktorApp<T, AktorGroup<Clock>> {
    type Clock = Clock;

    fn owner(&self) -> &AktorGroup<Clock> {
        &self.app
    }
}
impl<T: AktorOwner + ?Sized> AktorOwner for &T {
    type Clock = T::Clock;

    fn owner(&self) -> &AktorGroup<Self::Clock> {
        (**self).owner()
    }
}
impl<T: AktorOwner + ?Sized> AktorOwner for Rc<T> {
    type Clock = T::Clock;

    fn owner(&self) -> &AktorGroup<Self::Clock> {
        (**self).owner()
    }
}

#[must_use]
#[derive(Debug)]
pub struct AktorWork<T = (), E = Infallible> {
    pub handle: AktorWorkHandle,
    pub answer: AktorAnswer<T, E>,
}

pub struct AktorWorkHandle(Rc<State>);

pub type AktorWorkClosed = LocalFuture<'static, AktorGone>;

pub struct AktorAnswer<T = (), E = Infallible>(Rc<Reply<T, E>>);

struct Reply<T, E> {
    state: Rc<State>,
    result: RefCell<Option<AktorWent<T, E>>>,
    unread: RefCell<Option<Notification>>,
    taken: Cell<bool>,
}

type Notification = (AktorFailure, String);
type End<T, E> = Box<dyn FnOnce(AktorWent<T, E>, Option<Notification>)>;

pub trait AktorWorkEnd<T, E>: Sized {
    type Started;

    #[doc(hidden)]
    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) -> Self + 'static,
    ) -> (Self::Started, Finish<T, E>);
}

#[doc(hidden)]
pub struct Finish<T, E>(End<T, E>);

#[derive(Default)]
pub(super) struct Tasks {
    entries: RefCell<Vec<Task>>,
    pub closed: Cell<bool>,
}

pub(super) struct Task {
    state: Rc<State>,
    body: Option<Box<dyn Body>>,
}

struct State {
    owner: Rc<dyn LocalStop>,
    name: String,
    kind: AktorExecution,
    rules: JobRules,
    stops: AktorStops,
    stop: stop::Signal,
    stopping: OnceCell<crate::AktorInstant>,
    timer: fn(Duration) -> LocalFuture<'static, ()>,
    deadline: RefCell<Option<LocalFuture<'static, ()>>>,
    at: Cell<AktorAt>,
    done: Cell<bool>,
    changed: Event,
    waiting: RefCell<StoredWaker>,
}

trait Body {
    fn step(&mut self, state: &State, cx: Option<&mut Context<'_>>) -> Poll<()>;
}

struct Running<T, E> {
    future: Option<LocalFuture<'static, Result<T, ReturnedErr<E>>>>,
    end: Option<Finish<T, E>>,
    #[cfg(feature = "std")]
    turn: crate::turn::Turn,
}

impl<Owner, BodyFn, R, Mode, Form, T, E, End, Left>
    StartTask<kind::Task, BodyFn, End, (AktorGroup<Owner::Clock>, Mode, Form)> for Owner
where
    Owner: AktorOwner + ?Sized,
    BodyFn: FnOnce(AktorStopping) -> R + 'static,
    R: TaskResult<Mode, Future: 'static>,
    R::Output: AktorOutput<Form, Value = T, Err = E>,
    T: 'static,
    E: 'static,
    End: FnOnce(AktorWent<T, E>) -> Left + 'static,
    Left: AktorWorkEnd<T, E>,
{
    type Started = Left::Started;

    fn start_task(&self, setup: AktorTaskSetup, body: BodyFn, end: End) -> Self::Started {
        let kill = self.owner().killswitch();
        let state = Rc::new(State {
            owner: Rc::new(kill.clone()),
            name: setup.name,
            kind: Owner::Clock::EXECUTION,
            rules: JobRules {
                at_stop: setup.at_stop,
                if_it_ends: setup.if_it_ends,
                caller: core::panic::Location::caller(),
            },
            stops: setup.stops,
            stop: Default::default(),
            stopping: OnceCell::new(),
            timer: |grace| Owner::Clock::wait(Owner::Clock::deadline(grace)),
            deadline: RefCell::default(),
            at: Cell::new(AktorAt::Start),
            done: Cell::new(false),
            changed: Event::default(),
            waiting: RefCell::default(),
        });

        let (started, end) = Left::prepare(AktorWorkHandle(state.clone()), end);
        let stop = state.token();
        let future = Box::pin(async move { returned(TaskResult::into_future(body(stop)).await) });
        let body = Running {
            future: Some(future),
            end: Some(end),
            #[cfg(feature = "std")]
            turn: Default::default(),
        };

        kill.submit(Task {
            state,
            body: Some(Box::new(body)),
        });
        started
    }
}
