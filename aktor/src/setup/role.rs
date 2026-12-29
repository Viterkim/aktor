use super::*;

/// When two actors have the same state type, you can give them roles so you can't mix up their calls.
pub struct AktorRole<A, R> {
    pub actor: A,
    pub role: R,
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't have a role",
    label = "a role decides which functions you can call, and there's nothing to call here"
)]
pub trait Bind<R> {
    type Handle;
    fn bind(self) -> Self::Handle;
}

impl<G: AktorSetupGroup, A: Launch<G>, R: 'static> Launch<G> for AktorRole<A, R>
where
    A::Given: Bind<R, Handle: 'static>,
{
    type Inputs = A::Inputs;
    type Given = <A::Given as Bind<R>>::Handle;
    type Err = A::Err;
    type Shape = A::Shape;
    type Ready = BoundReady<A::Ready, R>;

    const KIND: AktorExecution = A::KIND;

    fn actor_name(&self) -> &str {
        self.actor.actor_name()
    }

    fn validate(&self) -> Result<(), AktorSetupError> {
        self.actor.validate()
    }

    fn launch(self, context: AktorStartContext<G>, inputs: A::Inputs) -> AktorLaunch<G, Self> {
        let ready = self.actor.launch_role::<R>(context, inputs)?;
        drop(self.role);

        Ok(BoundReady(ready, core::marker::PhantomData))
    }
}

#[derive(Debug)]
pub struct BoundReady<F, R>(F, core::marker::PhantomData<fn() -> R>);
impl<F, H, E, R> Future for BoundReady<F, R>
where
    F: Future<Output = Result<H, E>> + Unpin,
    H: Bind<R>,
{
    type Output = Result<H::Handle, E>;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        Pin::new(&mut self.0)
            .poll(cx)
            .map(|started| started.map(Bind::bind))
    }
}

impl<H: Bind<R>, Ready, R> Bind<R> for (H, Ready) {
    type Handle = (H::Handle, Ready);

    fn bind(self) -> Self::Handle {
        (self.0.bind(), self.1)
    }
}

#[cfg(aktor_browser_workers)]
impl<S: crate::AktorWebWorkerContract, R> Bind<R> for crate::AktorWebWorker<S> {
    type Handle = crate::AktorWebWorker<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(aktor_threads)]
impl<S: 'static, R> Bind<R> for crate::Aktor<S> {
    type Handle = crate::Aktor<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(aktor_task)]
impl<S: 'static, R> Bind<R> for crate::AktorOnTask<S> {
    type Handle = crate::AktorOnTask<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(feature = "local")]
impl<S, R> Bind<R> for crate::local::AktorLocal<S> {
    type Handle = crate::local::AktorLocal<S, R>;

    fn bind(self) -> Self::Handle {
        self.typed()
    }
}

#[cfg(aktor_cross_core)]
impl<S, R> Bind<R> for crate::cross_core::AktorCrossCore<S> {
    type Handle = crate::cross_core::AktorCrossCore<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

shows! {
    [A: core::fmt::Debug, R] AktorRole<A, R> (role =>
        actor: role.actor,
        role: core::any::type_name::<R>()
    );
}
