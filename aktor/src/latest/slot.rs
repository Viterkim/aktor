#[cfg(feature = "local")]
use crate::room::trim;
use crate::waker::StoredWaker;
#[cfg(feature = "local")]
use alloc::{
    rc::{Rc, Weak},
    vec::Vec,
};
#[cfg(feature = "local")]
use core::cell::{Cell, RefCell};
use core::task::Poll;

#[cfg(feature = "local")]
#[derive(Default)]
pub struct Sessions {
    callbacks: RefCell<Vec<Weak<dyn Fn()>>>,
    ended: Cell<usize>,
}
#[cfg(feature = "local")]
impl Sessions {
    pub fn register(&self, callback: &Rc<dyn Fn()>) {
        self.callbacks.borrow_mut().push(Rc::downgrade(callback));
    }

    pub fn ended(&self) {
        let mut callbacks = self.callbacks.borrow_mut();
        self.ended.set(self.ended.get() + 1);

        if self.ended.get() > callbacks.len() / 2 {
            callbacks.retain(|weak| weak.strong_count() != 0);
            trim(&mut callbacks);
            self.ended.set(0);
        }
    }

    pub fn active(&self) -> Vec<Rc<dyn Fn()>> {
        let mut callbacks = self.callbacks.borrow_mut();
        callbacks.retain(|weak| weak.strong_count() != 0);
        callbacks.iter().filter_map(Weak::upgrade).collect()
    }
}

pub enum Owner {
    Running,
    Closed,
    Lost,
}

pub enum Read<O> {
    Value(O),
    Closed,
    Lost,
}

pub struct Slot<I, O, Failure = ()> {
    pub pending: Option<I>,
    pub output: Option<O>,
    pub running: bool,
    pub senders: usize,
    pub discard_output: bool,
    pub loss_reported: bool,
    pub ended: bool,
    pub failed: Option<Failure>,
    pub wake: StoredWaker,
    #[cfg(any(aktor_shared_group, feature = "bevy"))]
    pub refused: bool,
}
impl<I, O, Failure> Slot<I, O, Failure> {
    pub fn new() -> Self {
        Self {
            pending: None,
            output: None,
            running: false,
            senders: 1,
            discard_output: false,
            loss_reported: false,
            ended: false,
            failed: None,
            wake: StoredWaker::default(),
            #[cfg(any(aktor_shared_group, feature = "bevy"))]
            refused: false,
        }
    }

    pub fn replace(&mut self, input: I) -> (Option<I>, Option<O>) {
        (self.pending.replace(input), self.output.take())
    }

    pub fn begin(&mut self) -> Option<I> {
        let input = self.pending.take()?;

        self.running = true;
        Some(input)
    }

    pub fn wants_output(&self) -> bool {
        !self.ended && self.failed.is_none() && self.pending.is_none() && !self.discard_output
    }

    pub fn finish(&mut self, output: Option<O>) -> (Option<O>, StoredWaker) {
        self.running = false;

        if self.wants_output() {
            (
                core::mem::replace(&mut self.output, output),
                self.wake.take(),
            )
        } else {
            (output, StoredWaker::default())
        }
    }

    pub fn fail(&mut self, failure: Failure) -> (Option<I>, Option<O>, StoredWaker) {
        self.failed = Some(failure);
        self.running = false;
        (self.pending.take(), self.output.take(), self.wake.take())
    }

    pub fn in_flight(&self) -> bool {
        self.pending.is_some() || self.running
    }

    pub fn poll(&mut self, owner: Owner, replacement: &mut StoredWaker) -> Poll<Read<O>> {
        if self.ended {
            return Poll::Ready(Read::Closed);
        }
        if self.failed.is_some() {
            return Poll::Ready(Read::Lost);
        }
        if let Some(output) = self.output.take() {
            return Poll::Ready(Read::Value(output));
        }

        let drained = self.senders == 0 && !self.in_flight();
        #[cfg(any(aktor_shared_group, feature = "bevy"))]
        let drained = drained && !(self.refused && crate::turn::Turn::answers_loss());

        if !drained {
            let waiting = match owner {
                Owner::Lost => return Poll::Ready(Read::Lost),
                Owner::Running => true,
                Owner::Closed => self.in_flight(),
            };
            if waiting {
                // Dropping a waker can drop its task. Drop the old one outside the lock.
                core::mem::swap(&mut self.wake, replacement);
                return Poll::Pending;
            }
        }

        self.ended = true;
        Poll::Ready(Read::Closed)
    }

    pub fn close_sender(&mut self) -> StoredWaker {
        self.senders -= 1;
        self.wake.take()
    }

    pub fn close_receiver(&mut self) -> (Option<O>, StoredWaker) {
        self.discard_output = true;
        (self.output.take(), self.wake.take())
    }
}

pub trait Input<I> {
    fn send(&self, input: I);
    fn clone_sender(&self);
    fn close_sender(&self);
}

macro_rules! sender {
    ($sender:ident) => {
        impl<I> Clone for $sender<I> {
            fn clone(&self) -> Self {
                self.input.clone_sender();
                Self {
                    input: self.input.clone(),
                }
            }
        }
        impl<I> Drop for $sender<I> {
            fn drop(&mut self) {
                self.input.close_sender();
            }
        }
        impl<I> $crate::latest::SendLatest<I> for $sender<I> {
            fn send(&self, input: I) {
                self.input.send(input);
            }
        }
        impl<I> $crate::latest::InstallSender<I> for $sender<I> {
            type Stored = Self;

            fn install(self) -> Self {
                self
            }
        }
    };
}
pub(crate) use sender;
