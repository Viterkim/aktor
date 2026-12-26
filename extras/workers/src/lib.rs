#[cfg(any(feature = "page", feature = "worker"))]
mod browser;
#[cfg(feature = "page")]
pub mod page;
#[cfg(any(feature = "page", feature = "shared"))]
mod round;
#[cfg(feature = "shared")]
pub mod shared;

use aktor::*;
use serde::{Deserialize, Serialize};

#[derive(Pak, Clone, PartialEq, Serialize, Deserialize)]
pub struct Row {
    id: u64,
    key: String,
    value: String,
}

#[derive(Pak, Clone, PartialEq, Serialize, Deserialize)]
pub enum Payload {
    Bytes(#[serde(with = "serde_bytes")] Vec<u8>),
    Rows(Vec<Row>),
}

pub struct Echo;

#[aktor]
pub async fn echo(_: &Echo, value: Payload) -> Payload {
    value
}
