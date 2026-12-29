use super::*;

impl<F, Args, S, R, X> OpenedTypes<Args> for F
where
    F: LocalStart<Args, Output = Result<AktorOpened<S, R>, X>>,
{
    type State = S;
    type Ready = R;
}

impl<F, G, Args, S, R, X> LocalStart<Args> for Opening<F, G, R>
where
    F: LocalStart<Args, Output = Result<AktorOpened<S, R>, X>>,
    G: AktorSetupGroup,
{
    type Output = Result<S, X>;

    async fn local_call(self, args: Args) -> Self::Output {
        let AktorOpened {
            state,
            opened: ready,
        } = self.start.local_call(args).await?;

        self.unread.store(ready);
        Ok(state)
    }
}

#[cfg(aktor_task)]
impl<F, G, Args, Fut, S, R, X> CallStart<Args> for Opening<F, G, R>
where
    F: CallStart<Args, Future = Fut>,
    Fut: Future<Output = Result<AktorOpened<S, R>, X>>,
    G: AktorSetupGroup,
{
    type Future = OpeningState<Fut, G, R>;

    fn call(self, args: Args) -> Self::Future {
        OpeningState {
            future: self.start.call(args),
            unread: self.unread,
        }
    }
}

#[cfg(aktor_task)]
impl<F, G, S, R, X> Future for OpeningState<F, G, R>
where
    F: Future<Output = Result<AktorOpened<S, R>, X>>,
    G: AktorSetupGroup,
{
    type Output = Result<S, X>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let AktorOpened {
            state,
            opened: ready,
        } = ready!(this.future.poll(cx))?;

        this.unread.store(ready);
        Poll::Ready(Ok(state))
    }
}

impl<F: InitShape<E>, G: AktorSetupGroup, R, E> InitShape<E> for Opening<F, G, R> {
    type Shape = F::Shape;
}

impl<G: AktorSetupGroup, R> Unread<G, R> {
    fn store(&self, ready: R) {
        lock::with(&self.value, |value| *value = Some(ready));
    }

    fn take(&self) -> Option<R> {
        lock::with(&self.value, Option::take)
    }
}
impl<G: AktorSetupGroup, R> Drop for Unread<G, R> {
    fn drop(&mut self) {
        let Some(value) = self.take() else {
            return;
        };

        if let Err(panics) = drop_error(value) {
            let failure = er_new!(self.source.clone(), panics);
            G::fail(&self.kill, AktorFailureInput::from_tree(failure));
        }
    }
}

impl<Started, H, G, R> Future for Opened<Started, G, R>
where
    Started: Future<Output = StartAnswer<H>> + Unpin,
    G: AktorSetupGroup,
{
    type Output = StartAnswer<(H, R)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let handle = ready!(Pin::new(&mut self.started).poll(cx))?;
        let ready = self.unread.take().er(AktorStartReason::OwnerGone)?;

        Poll::Ready(Ok((handle, ready)))
    }
}

impl<G, S, Args, Init, Kind, End, Signature> Launch<G>
    for AktorConfigured<S, OpenedInit<Init, Args>, Kind, End, Signature>
where
    G: AktorSetupGroup,
    S: 'static,
    Kind: AktorMode,
    Init: OpenedTypes<Args, State = S, Ready: 'static>,
    Plain<S, Init, Args, G, Kind, End, Signature>: Launch<G>,
{
    type Inputs = <Plain<S, Init, Args, G, Kind, End, Signature> as Launch<G>>::Inputs;
    type Given = (
        <Plain<S, Init, Args, G, Kind, End, Signature> as Launch<G>>::Given,
        Init::Ready,
    );
    type Err = <Plain<S, Init, Args, G, Kind, End, Signature> as Launch<G>>::Err;
    type Shape = <Plain<S, Init, Args, G, Kind, End, Signature> as Launch<G>>::Shape;
    type Ready =
        Opened<<Plain<S, Init, Args, G, Kind, End, Signature> as Launch<G>>::Ready, G, Init::Ready>;

    actor_fields!(Kind);

    fn launch(self, context: AktorStartContext<G>, inputs: Self::Inputs) -> AktorLaunch<G, Self> {
        let unread = Arc::new(Unread {
            value: lock::new(None),
            kill: context.group.killswitch(GroupCreation),
            source: AktorFailureSource::actor((), self.name.clone(), Self::KIND, AktorPhase::Drop),
        });

        let start = Opening {
            start: self.start.0,
            unread: unread.clone(),
        };
        let plain = Plain::<S, Init, Args, G, Kind, End, Signature> {
            name: self.name,
            kind: self.kind,
            start: AktorStart(start, PhantomData),
            end: self.end,
            hooks: self.hooks,
            capacity: self.capacity,
        };
        let started = plain.launch(context, inputs)?;

        Ok(Opened { started, unread })
    }
}

shows! {
    [F, G: AktorSetupGroup, R] Opening<F, G, R>;
    [Started, G: AktorSetupGroup, R] Opened<Started, G, R>;
}
#[cfg(aktor_task)]
shows! {
    [F, G: AktorSetupGroup, R] OpeningState<F, G, R>;
}
