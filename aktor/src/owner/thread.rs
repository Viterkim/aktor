use super::{
    last_word::{last_word, never_ran},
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
        stuck,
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
    } = serve::register(group, name.clone(), kind, handle.clone(), stuck)
        .er_with(|error| error.reason)?;

    let (owner_served, thread_served) = oneshot::channel();
    let served = Arc::new(Mutex::new(Some(served)));
    let owner_served = Arc::new(Mutex::new(Some(owner_served)));
    let (tell, started) = oneshot::channel();
    let life = kill.track_thread(stuck);
    let (joining, thread) = oneshot::channel();
    observe(&spawner, &job_owner, served, thread_served, thread)?;

    let owner = handle.clone();
    let registered = job_owner.clone();
    let owner_served_outer = owner_served.clone();
    let dedicated = Dedicated::spawn(name, Some(life), handle.finished.clone(), move || {
        let driver = match Driver::new(backend) {
            Ok(driver) => driver,
            Err(cause) => {
                let error = cause.er_share();
                never_ran(&owner_served, &job_owner, error.clone());
                let _ = tell.send(Err(error));
                return Some(());
            }
        };

        let served = lock(&owner_served).take().unwrap_or_else(|| consumed());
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
            stuck,
            clock: driver.clock(),
            ready: Box::new(move |started| {
                let _ = tell.send(Ok(started));
            }),
        };
        let kill = actor.job_owner.kill.clone();
        let serving = Box::pin(serve::serve::<Message, LocalWork, _, _, _>(actor));
        driver.block_on(kill.polled(serving));

        Some(())
    });

    let dedicated = match dedicated {
        Ok(dedicated) => dedicated,
        Err(error) => {
            let error = er_new!(error).er_share();
            never_ran(&owner_served_outer, &registered, error.clone());
            er_bail!(|_| AktorStartReason::SpawnFailed, error);
        }
    };

    let _ = joining.send(dedicated);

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
    served: LastWord,
    thread_served: oneshot::Receiver<Served>,
    thread: oneshot::Receiver<Dedicated<()>>,
) -> ErResult<(), LaunchErr> {
    let observer = owner.clone();
    let observer_served = served.clone();

    let observing = spawner.spawn_named("aktor observer", async move {
        let observe = async {
            let mut served = thread_served.await.ok()?;
            let Ok(thread) = thread.await else {
                return Some(served);
            };

            let joined = thread.join_async().await;
            served.outcome.after_thread_join(&observer.kill);
            if let Err(cause) = joined {
                let failure = er_new!(observer.source(AktorPhase::Join), cause);
                observer
                    .kill
                    .record_failure(AktorFailureInput::from_tree(failure), false, |_| {});
            }

            Some(served)
        };

        match Caught::new(observe).await {
            Ok(Some(served)) => last_word(&observer_served, served),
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
        never_ran(&served, owner, error.clone());
        er_bail!(|_| AktorStartReason::SpawnFailed, error);
    }

    Ok(())
}
