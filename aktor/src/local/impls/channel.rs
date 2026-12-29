use super::super::*;
use core::num::NonZeroU128;

pub fn channel(capacity: usize, producer: NonZeroU128) -> Channel {
    let owner = open(shared(capacity, producer));
    let handle = AktorLocal {
        membership: (),
        inner: owner.inner.clone(),
        role: PhantomData,
    };

    handle.inner.hold();
    (handle, owner)
}

#[cfg(aktor_cross_core)]
pub fn cross_core_channel<S>(
    capacity: usize,
    group: &crate::embassy::AktorGroup,
    name: &str,
) -> (crate::AktorCrossCore<S>, Owner) {
    let (handle, inbox) = crate::cross_core::channel::<()>(capacity, Some((group, name)));
    let owner = channel_with_inbox(group.producer(), inbox);

    (handle.with_membership(group.killswitch().actor_id()), owner)
}

#[cfg(aktor_cross_core)]
pub fn channel_with_inbox(producer: NonZeroU128, inbox: crate::cross_core::Inbox) -> Owner {
    let mut shared = shared(0, producer);
    shared.cross_core = Some(inbox);
    open(shared)
}

fn open(shared: Shared) -> Owner {
    Owner {
        inner: Rc::new(shared),
        hooks: hooks::CallHooks::NONE,
        #[cfg(aktor_browser_local)]
        page: false,
    }
}

fn shared(capacity: usize, producer: NonZeroU128) -> Shared {
    Shared {
        #[cfg(aktor_cross_core)]
        cross_core: None,
        queue: RefCell::new(Calls::new(capacity)),
        jobs: Default::default(),
        next_job: Cell::new(0),
        jobs_closed: Cell::new(false),
        closed: Event::default(),
        #[cfg(not(feature = "std"))]
        open: Cell::new(true),
        #[cfg(feature = "std")]
        stop: Default::default(),
        sessions: Sessions::default(),
        handles: Cell::new(0),
        owner_waker: Cell::new(None),
        completion: Rc::new(Completion {
            producer,
            group: RefCell::new(None),
            jobs: Default::default(),
            #[cfg(aktor_shared_group)]
            runner: Cell::new(false),
            lost: Default::default(),
            stopped: Default::default(),
            exit: Cell::new(crate::OwnerExit::Terminated),
            init: Cell::new(crate::InitState::NeverEntered),
            ready: Cell::new(None),
            result: Default::default(),
            diagnostics: RefCell::default(),
            cut: Cell::new(false),
            changed: Event::default(),
        }),
    }
}
