use super::*;
use crate::group::{Instant, telling::TIME_TO_ASK};
use std::collections::btree_map::Entry;

impl<Left> AktorAudioWorkletHandle<Left> {
    /// Stops it, also when you don't await this. After it your processor is dropped.
    pub fn close_now(&self) -> impl Future<Output = ()> + use<Left> {
        self.control.stop();
        self.wait_until_closed()
    }

    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<Left> {
        let heard = self.heard.clone();
        async move { heard.over.stopped().await }
    }

    /// What `end` returned. You can drop the handle and still await this. There's only one, asking again panics
    /// unless you dropped the first before it was done.
    #[must_use = "you only get it when you await it"]
    #[track_caller]
    pub fn result(&self) -> impl Future<Output = Left> + use<Left> {
        if self.heard.taken.replace(true) {
            panic!("what its `end` returned was already taken by an earlier result()");
        }
        let mut reply = Reply {
            heard: self.heard.clone(),
            done: false,
        };

        async move {
            reply.heard.over.stopped().await;
            reply.done = true;
            reply.heard.unheard.take();

            let Some(left) = reply.heard.left.take() else {
                crate::js::refuse("its `end` panicked, so there's no result");
            };
            left
        }
    }
}
impl<Left> Drop for AktorAudioWorkletHandle<Left> {
    fn drop(&mut self) {
        self.control.stop();
    }
}

impl<Left> Heard<Left> {
    pub fn unless_asked(self: Rc<Self>)
    where
        Left: 'static,
    {
        spawn_local(async move {
            let until = crate::group::shutdown_deadline(Instant::now(), TIME_TO_ASK);
            crate::group::shutdown::sleep_until(until).await;
            self.waited.set(true);
            if !self.taken.get() {
                self.tell();
            }
        });
    }

    fn tell(&self) {
        if let Some(report) = self.unheard.take() {
            tells(report);
        }
    }
}
impl<Left> Drop for Heard<Left> {
    fn drop(&mut self) {
        self.tell();
    }
}

impl<Left> Drop for Reply<Left> {
    fn drop(&mut self) {
        if !self.done {
            self.heard.taken.set(false);
            if self.heard.waited.get() {
                self.heard.tell();
            }
        }
    }
}

impl Playing {
    pub fn retire(self) {
        *lock::lock(&self.retired) = Some(self.processor);
    }
}

impl Pending {
    pub fn new(start: Start) -> Self {
        let mut starts = STARTS.guard();
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            if let Entry::Vacant(slot) = starts.entry(id) {
                slot.insert(start);
                return Self(id);
            }
        }
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        let unused = STARTS.guard().remove(&self.0);
        drop(unused);
    }
}

shows! {
    [Left] AktorAudioWorkletHandle<Left>;
}
