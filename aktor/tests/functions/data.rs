use aktor::{aktor, pakke, worker};
use er::*;

#[derive(Default)]
struct State(usize);

#[aktor(remote)]
async fn store(state: &mut State, _: String) {
    state.0 += 1;
}

#[tokio::test]
async fn registry_dispatch() -> ErTest {
    let registry = worker::AktorRegistry::for_remote::<State, ()>().er_test()?;
    let mut bytes = pakke::encode(&(String::from("config"),)).er_test()?;
    let mut state = State::default();
    registry
        .dispatch(&mut state, store::NAME.into(), bytes.clone())
        .await
        .er_test()?;
    assert_eq!(state.0, 1);

    bytes.truncate(bytes.len() - 1);
    let (error, _) = er_assert_err!(
        registry
            .dispatch(&mut state, store::NAME.into(), bytes)
            .await
    );
    assert_eq!(
        error.outcome,
        aktor::message::AktorDeliveryOutcome::NeverRan
    );
    assert_eq!(state.0, 1);

    Ok(())
}

#[test]
fn argument_names_are_part_of_a_call() -> ErTest {
    struct Old;
    struct New;

    #[aktor(remote, role = Old, name = "transfer")]
    async fn old(_: &State, to: u64, from: u64) {
        assert_ne!(to, from);
    }
    #[aktor(remote, role = New, name = "transfer")]
    async fn new(_: &State, _from: u64, to: u64) {
        assert_ne!(to, 0);
    }

    let client = worker::Operations::for_remote::<State, Old>();
    let server = worker::AktorRegistry::for_remote::<State, New>().er_test()?;
    assert_eq!(
        server.difference(&client.0[0]),
        "`transfer(to, from)` is `transfer(from, to)` on the server"
    );
    Ok(())
}
