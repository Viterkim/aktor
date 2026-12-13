use super::{Payload, Row};
use er::*;
use std::hint::black_box;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = performance)]
    fn now() -> f64;
}

#[cfg(feature = "shared")]
fn allocation(value: &Payload) -> *const () {
    match value {
        Payload::Bytes(bytes) => bytes.as_ptr().cast(),
        Payload::Rows(rows) => rows.as_ptr().cast(),
    }
}

#[derive(Er)]
pub struct RoundErr {
    reason: &'static str,
}
pub async fn round(
    input: &str,
    calls: u32,
    mut send: impl AsyncFnMut(Payload) -> ErResult<Payload, RoundErr>,
) -> ErResult<f64, RoundErr> {
    let bytes = |n| Payload::Bytes((0..n).map(|i| (i * 37 % 251) as u8).collect());
    let expected = match input {
        "1 MiB bytes" => bytes(1_048_576),
        "8 bytes" => bytes(8),
        "10,485 records" => Payload::Rows(
            (0..10_485)
                .map(|id| Row {
                    id,
                    key: format!("key-{id}"),
                    value: "abcdefghijklmnopqrstuvwxyz0123456789".repeat(2),
                })
                .collect(),
        ),
        _ => er_bail!("unknown input"),
    };

    let mut value = expected.clone();

    #[cfg(feature = "shared")]
    let pointer = allocation(&value);

    for _ in 0..3 {
        value = send(value).await?;
    }

    let start = now();

    for _ in 0..calls {
        value = send(value).await?;
        black_box(&value);
    }

    let elapsed = now() - start;

    if value != expected {
        er_bail!("worker changed the data");
    }

    #[cfg(feature = "shared")]
    if allocation(&value) != pointer {
        er_bail!("shared worker copied the vector");
    }

    Ok(elapsed)
}
