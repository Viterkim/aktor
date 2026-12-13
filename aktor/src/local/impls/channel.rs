use super::super::*;

pub fn channel<S, Clock>(
    capacity: usize,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> crate::message::AktorStateResult<Channel<S, Clock>> {
    if capacity == 0 {
        return Err(crate::message::AktorStateError::ZeroCapacity);
    }

    Ok(build(
        capacity,
        #[cfg(aktor_host_producer)]
        producer,
    ))
}

pub(crate) fn closed_channel<S, Clock>(
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> Channel<S, Clock> {
    let (handle, owner) = build(
        1,
        #[cfg(aktor_host_producer)]
        producer,
    );
    owner.inner.finish::<()>(Ok(()));
    (handle, owner)
}

fn build<S, Clock>(
    capacity: usize,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> Channel<S, Clock> {
    let inner = Rc::new(Inner {
        queue: RefCell::new(Calls::new(capacity)),
        services: Default::default(),
        prefer_service: Cell::new(false),
        sessions: RefCell::new(alloc::vec::Vec::new()),
        prune_at: Cell::new(64),
        cancelled: Cell::new(false),
        handles: Cell::new(1),
        jobs: Rc::new(jobs::Jobs {
            queued: Default::default(),
            closed: Event::default(),
            #[cfg(not(feature = "std"))]
            open: Cell::new(true),
            #[cfg(feature = "std")]
            stop: Default::default(),
            completion: Rc::new(Completed {
                #[cfg(aktor_host_producer)]
                producer,
                group: RefCell::new(None),
                #[cfg(aktor_shared_group)]
                runner: Cell::new(false),
                lost: Default::default(),
                cleanup_completed: Cell::new(false),
                init: Cell::new(crate::InitState::NeverEntered),
                ready: RefCell::new(None),

                diagnostics: Rc::new(RefCell::new(alloc::vec::Vec::new())),
                cut_call: Cell::new(false),
                ran_out: Cell::new(false),
                changed: Event::default(),
            }),
        }),
        owner_waker: Cell::new(None),
        space: Event::default(),
    });

    let result = Rc::new(Published {
        outcome: RefCell::new(None),
        later: RefCell::new(alloc::vec::Vec::new()),
    });
    (
        AktorLocal {
            membership: (),
            result: result.clone(),
            inner: inner.clone(),
            role: PhantomData,
        },
        Owner {
            inner: Rc::new(OwnerState {
                mailbox: inner,
                result,
            }),
            hooks: hooks::CallHooks::NONE,
            #[cfg(aktor_browser_local)]
            page: false,
        },
    )
}
