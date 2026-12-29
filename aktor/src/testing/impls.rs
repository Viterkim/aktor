use super::*;
use core::any::type_name;

impl<S, Role> Preset<S, Role> {
    pub fn new(handlers: impl IntoIterator<Item = Handler<S, Role>>) -> Self {
        let mut entries: Vec<Entry> = Vec::new();
        for handler in handlers {
            let entry = handler.entry;
            if let Some(previous) = entries
                .iter_mut()
                .find(|previous| previous.body == entry.body)
            {
                *previous = entry;
            } else {
                entries.push(entry);
            }
        }

        Self {
            handlers: Handlers { entries },
            state: PhantomData,
        }
    }
}

impl<S, Role> From<Preset<S, Role>> for Handlers {
    fn from(preset: Preset<S, Role>) -> Self {
        preset.handlers
    }
}

impl<F, I: 'static, O: 'static> Run for Callback<F, I, O>
where
    F: AsyncFnMut(I) -> O + Send + 'static,
{
    fn run(
        &mut self,
        name: &'static str,
        input: Value,
    ) -> LocalFuture<'_, ErResult<Value, HandlerErr>> {
        Box::pin(async move {
            let input = input
                .downcast::<I>()
                .er_val(|_| HandlerErr::wrong_input(name, type_name::<I>()))?;
            let output = (self.function)(*input).await;

            Ok(Box::new(output) as Value)
        })
    }
}

impl Handlers {
    pub async fn run(&mut self, name: &'static str, input: Value) -> ErResult<Value, HandlerErr> {
        let mut handlers = (0..self.entries.len()).filter(|&at| self.entries[at].name == name);

        let (Some(at), None) = (handlers.next(), handlers.next()) else {
            er_bail!(self.missing(name));
        };

        self.entries[at].handler.run(name, input).await
    }

    #[cfg(aktor_threads)]
    pub(super) async fn run_local(
        &mut self,
        name: &'static str,
        body: TypeId,
        input: Value,
    ) -> ErResult<Value, HandlerErr> {
        let Some(at) = self.entries.iter().position(|entry| entry.body == body) else {
            er_bail!(self.missing(name));
        };

        self.entries[at].handler.run(name, input).await
    }

    fn missing(&self, name: &'static str) -> HandlerErr {
        let handlers = self
            .entries
            .iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>();
        HandlerErr::missing(name, handlers)
    }
}

shows! {
    [S, Role] Preset<S, Role>;
    [S, Role] Handler<S, Role>;
    [] Handlers;
}
