use super::*;
use crate::AktorWentError;
use core::{
    pin::Pin,
    task::{Context, Poll, ready},
};
use std::collections::btree_map::Entry;

impl AktorAudioEnd for () {
    type Started = AktorAudioWorkletHandle;

    fn prepare(handle: AktorAudioWorkletHandle, _: AktorAudioWorkletAnswer) -> Self::Started {
        handle
    }

    fn into_went(self) -> Option<AktorWent> {
        None
    }
}
impl AktorAudioEnd for AktorToApp {
    type Started = AktorAudioWorkletHandle;

    fn prepare(handle: AktorAudioWorkletHandle, _: AktorAudioWorkletAnswer) -> Self::Started {
        handle
    }

    fn into_went(self) -> Option<AktorWent> {
        Some(self.0)
    }
}
impl AktorAudioEnd for AktorReturn {
    type Started = AktorAudioWorklet;

    fn prepare(handle: AktorAudioWorkletHandle, answer: AktorAudioWorkletAnswer) -> Self::Started {
        AktorAudioWorklet { handle, answer }
    }

    fn into_went(self) -> Option<AktorWent> {
        Some(self.0)
    }
}

impl AktorAudioWorkletHandle {
    /// Request a stop now. The future completes after Aktor drops the processor and runs `end`.
    /// A trap skips the processor's destructor. The wait still completes.
    pub fn close_now(&self) -> impl Future<Output = ()> + use<> {
        self.control.stop();
        self.wait_until_closed()
    }

    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<> {
        let finished = self.finished.clone();
        async move { finished.stopped().await }
    }
}
impl Drop for AktorAudioWorkletHandle {
    fn drop(&mut self) {
        self.control.stop();
    }
}

impl AktorAudioWorkletAnswer {
    /// Returns true once `end` finishes, even after you read the answer.
    pub fn is_finished(&self) -> bool {
        self.finished.is_stopping()
    }

    /// Wait without taking the answer.
    pub async fn finished(&self) {
        self.finished.stopped().await;
    }

    pub fn poll_finished(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.answer.is_none() {
            crate::message::consumed();
        }
        self.finished.listen(&mut self.waiting, cx)
    }

    /// Returns `None` before `end` finishes or if you already took the answer.
    pub fn try_take(&mut self) -> Option<Result<(), (AktorWentError, String)>> {
        if !self.is_finished() {
            return None;
        }
        self.answer.take()?.went.take().map(AktorWent::into_result)
    }
}
impl Future for AktorAudioWorkletAnswer {
    type Output = Result<(), (AktorWentError, String)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        ready!(self.poll_finished(cx));

        Poll::Ready(
            self.try_take()
                .unwrap_or_else(|| crate::message::consumed()),
        )
    }
}
impl Drop for AktorAudioWorkletAnswer {
    fn drop(&mut self) {
        self.finished.forget(self.waiting);
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if let Some((name, verdict)) = self.unreported.take()
            && let Some(went) = self.went.take()
            && let Some(report) = went.report()
        {
            report_to_open_app(
                name,
                crate::AktorWhat::Thread,
                None,
                (verdict, report.to_owned()),
            );
        }
    }
}

impl Playing {
    pub fn retire(self) {
        *self.retired.guard() = Some(self.processor);
    }
}

impl Pending {
    pub fn new(start: Start) -> Self {
        let mut starts = STARTS.guard();
        loop {
            let id = next_id();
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
    [] AktorAudioWorkletHandle;
    [] AktorAudioWorkletAnswer;
}
