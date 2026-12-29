#[track_caller]
pub fn call<S: 'static, Role, O, F>(
    actor: &aktor::Aktor<S, Role>,
    work: F,
) -> aktor::message::AktorRequest<S, O>
where
    F: for<'s> AsyncFnOnce(&'s mut S) -> O + Send + 'static,
    O: Send + 'static,
{
    aktor::dispatch::WriteCall::dispatch(
        actor,
        aktor::AktorOperation {
            name: core::any::type_name_of_val(&work),
            caller: core::panic::Location::caller(),
        },
        async |state: &mut S, work: F| work(state).await,
        work,
        |mut state, work| async move {
            let value = work(&mut state).await;
            (state, value)
        },
    )
}
