pub mod read;
pub mod write;

#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
pub use rusqlite::Connection;

use aktor::AktorData;
use deser::{Deserialize, Serialize};
use er::*;

// We need the state type on the page to route calls, even though we only open SQLite in the worker.
#[cfg(all(target_family = "wasm", not(feature = "worker")))]
pub enum Connection {}

#[derive(AktorData, Er, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageError {
    Sql,
    Missing(String),
}
