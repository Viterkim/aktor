use super::*;
use crate::local::{self, Handle};
use crate::setup::{
    AktorLaunch, AktorMode, InvalidMember, Member, closures::AktorEndCall, closures::EachHook,
    group::Launch, kind::BrowserLocal, local::closed_local_handle,
};
use crate::types::output::JobFailed;
use crate::{
    AktorExecution, AktorFailureSource, AktorGroup, AktorNew, AktorPhase, AktorStart,
    AktorStartReason,
    start_context::{AktorStartContext, GroupCreation},
};
use alloc::rc::Rc;
use core::cell::Cell;
use er::*;

/// The page actor's handle, what the work gets.
type Page<S, End> = Handle<S, (), local::clock::Browser, End>;

impl<S, Init, Run, Fut, O, IE, X, E, End, EM, Before, After> Member
    for AktorNew<S, AktorWork<Init>, BrowserLocal, End, (EM, IE, E), Before, After>
where
    S: 'static,
    Init: WorkInit<Page<S, End::Error>, State = S, Opened = (), Run = Run, Error = X> + 'static,
    Init::Inputs: 'static,
    Init::Future: 'static,
    Run: FnOnce(Page<S, End::Error>) -> Fut + 'static,
    Fut: Future<Output = O> + 'static,
    O: WorkOutput<E> + 'static,
    IE: 'static,
    X: Into<(IE, String)> + 'static,
    E: 'static,
    End: AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
    EM: 'static,
    Before: EachHook<<BrowserLocal as AktorMode>::Each<S>>,
    After: EachHook<<BrowserLocal as AktorMode>::Each<S>>,
{
    type Inputs = Init::Inputs;

    type Dependency = Page<S, End::Error>;
    type Membership = AktorWork<Init>;
    type Group = AktorGroup;
    type Handles = Working<Page<S, End::Error>, O::Product>;
    type Pending = Self::Handles;
    type Opened = ();
    type Error = IE;
}

impl<S, Init, Run, Fut, O, IE, X, E, End, EM, Before, After> Launch
    for AktorNew<S, AktorWork<Init>, BrowserLocal, End, (EM, IE, E), Before, After>
where
    S: 'static,
    Init: WorkInit<Page<S, End::Error>, State = S, Opened = (), Run = Run, Error = X> + 'static,
    Init::Inputs: 'static,
    Init::Future: 'static,
    Run: FnOnce(Page<S, End::Error>) -> Fut + 'static,
    Fut: Future<Output = O> + 'static,
    O: WorkOutput<E> + 'static,
    IE: 'static,
    X: Into<(IE, String)> + 'static,
    E: 'static,
    End: AktorEndCall<S, EM> + 'static,
    End::Error: 'static,
    EM: 'static,
    Before: EachHook<<BrowserLocal as AktorMode>::Each<S>>,
    After: EachHook<<BrowserLocal as AktorMode>::Each<S>>,
{
    fn validate(&self, _: GroupCreation) -> Result<(), InvalidMember<'_>> {
        crate::setup::impls::validate_fields(&self.name, self.capacity, &self.hooks.intervals)
    }

    fn needs_tokio_group(&self, _: GroupCreation) -> bool {
        false
    }

    fn actor_name(&self, _: GroupCreation) -> &str {
        &self.name
    }

    fn dependency(
        _: GroupCreation,
        pending: &<Self as Member>::Pending,
    ) -> <Self as Member>::Dependency {
        pending.actor.clone()
    }

    fn opened(
        _: GroupCreation,
        pending: <Self as Member>::Pending,
    ) -> crate::setup::group::OpenResult<Self> {
        Ok((pending, ()))
    }

    fn begin(&self, _: GroupCreation, group: &mut AktorGroup) -> ErResult<(), AktorStartReason> {
        group.start().er_with(|error| error.start_reason())
    }

    fn closed(_: GroupCreation, name: &str, group: &AktorGroup) -> <Self as Member>::Pending {
        Working {
            bind: core::convert::identity,
            actor: closed_local_handle(name, group, AktorExecution::BrowserLocal),
            committed: oneshot::channel().0,
            product: WorkProduct {
                product: Arc::default(),
            },
        }
    }

    fn launch(
        self,
        context: AktorStartContext<AktorGroup>,
        inputs: Init::Inputs,
    ) -> AktorLaunch<Self> {
        let kill = context.group.killswitch();
        let name = self.name.clone();
        let AktorWork {
            init,
            policy,
            caller,
        } = self.start;

        // `start` makes the work, it runs once the runner committed, which only happens after
        // `start` returned.
        let made = Rc::new(Cell::new(None));
        let making = made.clone();
        let setup = AktorNew::<_, _, _, _, (EM, IE), _, _> {
            name: self.name,
            kind: self.kind,
            start: AktorStart::Try(async move || {
                let ((state, run), ()) = init.initialize(inputs).await.into_job()?;
                making.set(Some(run));

                Ok::<_, (IE, String)>(state)
            }),
            end: self.end,
            hooks: self.hooks,
            capacity: self.capacity,
        };
        let (actor, ready, owners) = Launch::launch(setup, context, ())?;

        let slot = Arc::new(Mutex::new(None));
        let product = WorkProduct {
            product: slot.clone(),
        };
        let (committed, gate) = oneshot::channel();
        let stopping = kill.wait_stopping();
        let work = async move {
            // A dropped gate only means the runner never committed, nothing failed here.
            let actor = tokio::select! {
                biased;
                result = gate => result.ok(),
                () = stopping => None,
            };
            let (Some(actor), Some(run)) = (actor, made.take()) else {
                return;
            };

            match run(actor).await.into_job() {
                // A product that lands after the close report froze never counts, result()
                // says the runner ended like the report does.
                Ok(value) => {
                    kill.before_report(|| *slot.lock() = Some(O::product(Ok(value))));
                    kill.retire_self();
                }
                // The error only goes on when its failure made it into the report.
                Err((error, report)) => {
                    let failed = JobFailed {
                        error_type: core::any::type_name::<E>(),
                    };
                    let failure = er_new!(
                        AktorFailureSource::actor(
                            (),
                            name,
                            AktorExecution::BrowserLocal,
                            AktorPhase::Background
                        ),
                        failed.er_save("job", report)
                    );

                    drop(kill.record_keeping(
                        failure.into(),
                        false,
                        None,
                        |_| {},
                        || {
                            *slot.lock() = Some(O::product(Err(error)));
                        },
                    ));
                }
            }
        };
        actor.admit_job::<(), Infallible>(work, policy, caller, false);

        let working = Working {
            bind: core::convert::identity,
            actor,
            committed,
            product,
        };
        Ok((working, ready, owners))
    }
}
