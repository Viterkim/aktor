use aktor::AktorData;
use er::*;
use serde::{Deserialize, Serialize};

pub mod read;
pub mod write;

#[derive(AktorData, Er, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageError {
    Sql,
    Missing(String),
}
