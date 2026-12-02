use super::super::*;

/// Create a standalone mailbox using the host clock for timeouts.
pub fn channel<S, E, Clock>(
    capacity: usize,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> crate::message::AktorStateResult<Channel<S, E, Clock>> {
    if capacity == 0 {
        return Err(crate::message::AktorStateError::ZeroCapacity);
    }

    Ok(build(
        capacity,
        #[cfg(aktor_host_producer)]
        producer,
    ))
}

/// One slot for a handle whose actor never launched, the caller closes it right away.
pub(crate) fn closed_channel<S, Clock, End>(
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> Channel<S, End, Clock> {
    let (handle, owner) = build(
        1,
        #[cfg(aktor_host_producer)]
        producer,
    );
    owner.inner.finish(Ok(()));
    (handle, owner)
}

fn build<S, E, Clock>(
    capacity: usize,
    #[cfg(aktor_host_producer)] producer: core::num::NonZeroU128,
) -> Channel<S, E, Clock> {
    let inner = Rc::new(Inner {
        queue: RefCell::new(VecDeque::new()),
        services: Default::default(),
        prefer_service: Cell::new(false),
        sessions: RefCell::new(alloc::vec::Vec::new()),
        prune_at: Cell::new(64),
        open: Cell::new(true),
        cancelled: Cell::new(false),
        handles: Cell::new(1),
        capacity,
        jobs: jobs::Jobs::default(),
        owner_waker: RefCell::new(None),
        space: Event::default(),
        closed: Event::default(),
        completion: Rc::new(Completed {
            #[cfg(aktor_host_producer)]
            producer,
            group: RefCell::new(None),
            lost: Default::default(),
            refused: Default::default(),
            returned: Default::default(),
            cleanup_completed: Cell::new(false),
            init: Cell::new(crate::InitState::NeverEntered),
            ready: RefCell::new(None),

            diagnostics: Rc::new(RefCell::new(alloc::vec::Vec::new())),
            cut_call: Cell::new(false),
            ran_out: Cell::new(false),
            changed: Event::default(),
        }),
    });

    let result = Rc::new(Published {
        outcome: RefCell::new(None),
        later: RefCell::new(alloc::vec::Vec::new()),
    });
    (
        Handle {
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
        },
    )
}
