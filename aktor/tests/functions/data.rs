use aktor::{
    Pak, aktor,
    dispatch::DataCodec,
    pakke,
    worker::{self, Codec},
};

use er::*;

#[derive(Pak, Debug, PartialEq)]
struct Record {
    key: String,
    bytes: Vec<u8>,
    #[pak(skip)]
    local: usize,
}

#[derive(Default)]
struct State(usize);

#[derive(Pak, Er)]
struct EmptyKey;

#[cfg_attr(all(feature = "remote", unix), aktor(remote))]
#[cfg_attr(not(all(feature = "remote", unix)), aktor)]
async fn store(state: &mut State, record: Record) -> Result<Record, (EmptyKey, String)> {
    state.0 += 1;
    (!record.key.is_empty()).then_some(record).er(())
}

#[tokio::test]
async fn data_codec() -> ErTest {
    let mut state = State::default();
    let input = Record {
        key: "config".into(),
        bytes: vec![37; 1024],
        local: 42,
    };
    let saved = store(&mut state, input).await.er_test()?;
    let bytes = pakke::encode(&saved).er_test()?;
    let decoded: Record = pakke::decode(&bytes).er_test()?;
    assert_eq!(decoded.local, 0);

    let error = er_assert_err!(<DataCodec as Codec<Record>>::decode(&[255]));
    assert!(error.er_report().contains("PakReason::Truncated"));
    assert!(worker::Operations::for_actor::<State, ()>().0[0].ends_with("[pakke]"));

    Ok(())
}

#[cfg(all(feature = "remote", unix))]
#[tokio::test]
async fn registry_dispatch() -> ErTest {
    let registry = worker::Registry::for_remote::<State, ()>().er_test()?;
    let record = Record {
        key: "config".into(),
        bytes: vec![37],
        local: 0,
    };
    let mut bytes = pakke::encode(&(record,)).er_test()?;
    let mut state = State::default();
    let output = registry
        .dispatch(&mut state, store::NAME.into(), bytes.clone())
        .await
        .er_test()?;
    let saved: Result<Record, (EmptyKey, String)> = pakke::decode(&output).er_test()?;
    assert_eq!(saved.er_test()?.key, "config");
    assert_eq!(state.0, 1);

    bytes.truncate(bytes.len() - 1);
    let (error, _) = er_assert_err!(
        registry
            .dispatch(&mut state, store::NAME.into(), bytes)
            .await
    );
    assert_eq!(error.cause, aktor::worker::WorkerCause::Codec);
    assert_eq!(state.0, 1);

    Ok(())
}
