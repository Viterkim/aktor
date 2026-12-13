pub mod read;
pub mod write;

#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
pub use rusqlite::Connection;

use aktor::AktorData;
use er::*;
use serde::{Deserialize, Serialize};

// The page needs the state type to route calls, but never opens SQLite.
#[cfg(all(target_family = "wasm", not(feature = "worker")))]
pub enum Connection {}

#[derive(AktorData, Er, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageError {
    Sql,
    Missing(String),
}
