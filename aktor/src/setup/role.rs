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

impl<G: AktorSetupGroup, A: Launch<G>, R> Launch<G> for AktorRole<A, R>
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
        let ready = self.actor.launch(context, inputs)?;
        drop(self.role);

        Ok(BoundReady(ready, core::marker::PhantomData))
    }
}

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

#[cfg(any(
    aktor_dedicated,
    all(feature = "wasm_browser_workers", target_family = "wasm")
))]
impl<H: Bind<R>, Ready, R> Bind<R> for (H, Ready) {
    type Handle = (H::Handle, Ready);

    fn bind(self) -> Self::Handle {
        (self.0.bind(), self.1)
    }
}

#[cfg(aktor_dedicated)]
impl<S: 'static, R> Bind<R> for crate::Aktor<S> {
    type Handle = crate::Aktor<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(any(all(feature = "tokio", not(target_family = "wasm")), feature = "bevy"))]
impl<S: 'static, R> Bind<R> for crate::AktorTask<S> {
    type Handle = crate::AktorTask<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(feature = "local")]
impl<S, R> Bind<R> for crate::local::AktorLocal<S> {
    type Handle = crate::local::AktorLocal<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}

#[cfg(aktor_cross_core)]
impl<S, R> Bind<R> for crate::cross_core::AktorCrossCore<S> {
    type Handle = crate::cross_core::AktorCrossCore<S, R>;

    fn bind(self) -> Self::Handle {
        self.bind_role()
    }
}
