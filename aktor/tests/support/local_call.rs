use aktor::call::PushRequest;

#[track_caller]
pub fn local_call<S, Role, O, F>(
    actor: &aktor::AktorLocal<S, Role>,
    work: F,
) -> impl PushRequest<Output = O>
where
    S: 'static,
    O: 'static,
    F: AsyncFnOnce(&mut S) -> O + 'static,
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
