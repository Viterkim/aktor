use super::*;

impl<T: 'static, E: 'static> AktorWorkEnd<T, E> for () {
    type Started = AktorWorkHandle;

    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) + 'static,
    ) -> (Self::Started, Finish<T, E>) {
        (handle, Finish(Box::new(move |went, _| end(went))))
    }
}
impl<T: 'static, E: 'static> AktorWorkEnd<T, E> for AktorToApp<T, E> {
    type Started = AktorWorkHandle;

    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) -> Self + 'static,
    ) -> (Self::Started, Finish<T, E>) {
        let owner = handle.0.owner.clone();
        let finish = Finish(Box::new(move |went, unread| {
            if let Some(error) = unread {
                owner.report_failure(error);
            }
            drop(end(went));
        }));

        (handle, finish)
    }
}
impl<T: 'static, E: 'static> AktorWorkEnd<T, E> for AktorReturn<T, E> {
    type Started = AktorWork<T, E>;

    fn prepare(
        handle: AktorWorkHandle,
        end: impl FnOnce(AktorWent<T, E>) -> Self + 'static,
    ) -> (Self::Started, Finish<T, E>) {
        let reply = Rc::new(Reply {
            state: handle.0.clone(),
            result: RefCell::default(),
            unread: RefCell::default(),
            taken: Cell::new(false),
        });
        let answer = AktorAnswer(reply.clone());
        let finish = Finish(Box::new(move |went, unread| {
            *reply.unread.borrow_mut() = unread;
            let AktorReturn(went) = end(went);
            *reply.result.borrow_mut() = Some(went);
        }));

        (AktorWork { handle, answer }, finish)
    }
}

impl<T, E> Drop for Reply<T, E> {
    fn drop(&mut self) {
        if let Some(error) = self.unread.take() {
            self.state.owner.report_failure(error);
        }
        contain(
            || drop(self.result.take()),
            |error| self.state.panic(AktorAt::Drop, error),
        );
    }
}

impl State {
    pub fn running(&self) -> Option<AktorRunning> {
        (!self.done.get()).then(|| AktorRunning {
            name: self.name.clone(),
            what: AktorWhat::Task,
            line: Some(self.rules.caller),
            at: self.at.get(),
            stopping: self.stopping.get().copied(),
            at_stop: Some(self.rules.at_stop),
        })
    }

    async fn finished(&self) {
        let listener = self.changed.listen();
        poll_fn(|cx| {
            listener.register(cx);
            if self.done.get() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

impl AktorWorkHandle {
    pub fn running(&self) -> Option<AktorRunning> {
        self.0.running()
    }

    pub fn is_finished(&self) -> bool {
        self.0.done.get()
    }

    pub fn close_now(&self) -> AktorWorkClosed {
        self.0.request_stop();
        let state = self.0.clone();

        Box::pin(async move {
            state.finished().await;
            AktorGone::Yes
        })
    }

    pub fn wait_until_closed(&self) -> impl Future<Output = ()> + use<> {
        let state = self.0.clone();
        async move { state.finished().await }
    }
}
impl Drop for AktorWorkHandle {
    fn drop(&mut self) {
        if self.0.stops == AktorStops::WhenDropped && self.0.at.get() != AktorAt::End {
            self.0.request_stop();
        }
    }
}

impl<T, E> AktorAnswer<T, E> {
    pub fn is_finished(&self) -> bool {
        self.0.state.done.get()
    }

    pub async fn finished(&self) {
        self.0.state.finished().await
    }

    pub fn poll_finished(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if !self.is_finished() {
            event::register(&self.0.state.waiting, cx.waker());
        }

        if self.is_finished() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    pub fn stop(&self) {
        self.0.state.request_stop();
    }

    pub fn worker_crash(&self) -> Option<&crate::AktorWorkerCrash> {
        None
    }

    pub fn try_take(&mut self) -> Option<Result<T, (AktorWentError<E>, String)>> {
        if !self.is_finished() || self.0.taken.replace(true) {
            return None;
        }

        let went = self
            .0
            .result
            .take()
            .unwrap_or_else(|| AktorWent::Crashed("task end did not return an answer".into()));
        drop(self.0.unread.take());
        drop(self.0.state.waiting.take());
        Some(went.into_result())
    }
}
impl<T, E> Future for AktorAnswer<T, E> {
    type Output = Result<T, (AktorWentError<E>, String)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        core::task::ready!(self.poll_finished(cx));
        Poll::Ready(self.try_take().unwrap_or_else(|| consumed()))
    }
}
impl<T, E> Drop for AktorAnswer<T, E> {
    fn drop(&mut self) {
        drop(self.0.state.waiting.take());
    }
}

shows! {
    [T, E] Finish<T, E>;
    [] AktorWorkHandle (handle => name: handle.0.name);
    [T, E] AktorAnswer<T, E> (answer => finished: answer.is_finished());
}
