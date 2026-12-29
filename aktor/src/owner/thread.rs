use super::{
    outcome::{fail_before_start, send_outcome},
    *,
};
use crate::{
    AktorExecution, AktorFailureInput, AktorGroup, AktorPhase,
    executor::{BuildRuntimeErr, Driver, Spawner},
    group::shutdown::drop_panic,
    listener::Dedicated,
    lock::lock,
    message::consumed,
    owner_tasks::LocalWork,
    panic::{Caught, panics_in},
    serve::{Registered, Serve},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ThreadBackend {
    #[cfg(aktor_tokio)]
    Tokio,
    #[cfg(aktor_std_thread)]
    Std,
}

pub(crate) fn launch(
    group: &mut AktorGroup,
    backend: ThreadBackend,
    ThreadSetup {
        name,
        capacity,
        start,
        end,
        hooks,
        intervals,
    }: ThreadSetup,
) -> ErResult<Launched<BuildRuntimeErr>, LaunchErr> {
    let (kind, spawner) = prepare(group, backend, &name)?;
    let kill = group.killswitch();
    let (handle, mailbox) = crate::queue::channel(capacity);

    let Registered {
        force,
        job_owner,
        served,
        ..
    } = serve::register(group, name.clone(), kind, handle.clone()).er_with(|error| error.reason)?;

    let (owner_tx, outcome_rx) = oneshot::channel();
    let served = Arc::new(Mutex::new(Some(served)));
    let owner_tx = Arc::new(Mutex::new(Some(owner_tx)));
    let (start_tx, started) = oneshot::channel();
    let life = kill.track_thread();
    let (thread_tx, thread) = oneshot::channel();
    observe(&spawner, &job_owner, served, outcome_rx, thread)?;

    let owner = handle.clone();
    let registered = job_owner.clone();
    let startup_outcome = owner_tx.clone();
    let dedicated = Dedicated::spawn(name, Some(life), handle.finished.clone(), move || {
        let driver = match Driver::new(backend) {
            Ok(driver) => driver,
            Err(cause) => {
                let error = cause.er_share();
                fail_before_start(&owner_tx, &job_owner, error.clone());
                let _ = start_tx.send(Err(error));
                return Some(());
            }
        };

        let served = lock(&owner_tx).take().unwrap_or_else(|| consumed());
        let actor = Serve::<Message, ThreadStart, ThreadEnd> {
            report: serve::Report::new(served, job_owner.clone(), mailbox.admission.clone()),
            mailbox,
            handle: Arc::downgrade(&owner),
            force,
            job_owner,
            start: start(),
            end,
            hooks,
            intervals,
            clock: driver.clock(),
            ready: Box::new(move |started| {
                let _ = start_tx.send(Ok(started));
            }),
        };
        let serving = Box::pin(serve::serve::<Message, LocalWork, _, _, _>(actor));
        driver.block_on(serving);

        Some(())
    });

    let dedicated = match dedicated {
        Ok(dedicated) => dedicated,
        Err(error) => {
            let error = er_new!(error).er_share();
            fail_before_start(&startup_outcome, &registered, error.clone());
            er_bail!(|_| AktorStartReason::SpawnFailed, error);
        }
    };

    let _ = thread_tx.send(dedicated);

    Ok(Launched {
        handle,
        kill,
        owner: registered,
        started,
    })
}

fn prepare(
    group: &AktorGroup,
    backend: ThreadBackend,
    name: &str,
) -> ErResult<(AktorExecution, Spawner), LaunchErr> {
    let kind = match backend {
        #[cfg(aktor_std_thread)]
        ThreadBackend::Std => AktorExecution::StdThread,
        #[cfg(aktor_tokio)]
        ThreadBackend::Tokio => AktorExecution::TokioThread,
    };

    match group.spawner(backend) {
        Ok(spawner) => Ok((kind, spawner)),
        Err(cause) => {
            let reason = cause.top.start_reason();
            let failure = cause.er_share();
            let kill = group.killswitch();
            kill.record_unstarted(name, kind);
            kill.fail_startup(AktorFailureInput::from_tree(er_new!(
                crate::AktorFailureSource::actor((), name, kind, AktorPhase::Start),
                failure.clone()
            )));
            er_bail!(|_| reason, failure);
        }
    }
}

fn observe(
    spawner: &Spawner,
    owner: &Arc<JobOwner>,
    served: OutcomeSender,
    outcome_rx: oneshot::Receiver<Served>,
    thread: oneshot::Receiver<Dedicated<()>>,
) -> ErResult<(), LaunchErr> {
    let observer = owner.clone();
    let observer_tx = served.clone();

    let observing = spawner.spawn_named("aktor observer", async move {
        let observe = async {
            let served = outcome_rx.await.ok();
            let Ok(thread) = thread.await else {
                return served;
            };

            let failed = |cause| {
                let failure = er_new!(observer.source(AktorPhase::Join), cause);
                observer.kill.fail(AktorFailureInput::from_tree(failure));
            };
            if let Err(cause) = thread.join_async(failed).await {
                failed(cause);
            }

            let mut served = served?;
            served.outcome.after_thread_join(&observer.kill);
            Some(served)
        };

        match Caught::new(observe).await {
            Ok(Some(served)) => send_outcome(&observer_tx, served),
            Ok(None) => {}
            Err(payload) => {
                observer.kill.fail(AktorFailureInput::from_tree(er_new!(
                    observer.source(AktorPhase::Join),
                    panics_in(&payload)
                )));
                drop_panic(payload, &observer.kill, observer.source(AktorPhase::Drop));
            }
        }
    });

    if let Err(error) = observing {
        let error = error.er_share();
        fail_before_start(&served, owner, error.clone());
        er_bail!(|_| AktorStartReason::SpawnFailed, error);
    }

    Ok(())
}
