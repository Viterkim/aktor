#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
pub mod disk;
pub mod read;
#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
pub mod store;
pub mod write;

#[cfg(any(not(target_family = "wasm"), feature = "worker"))]
pub use store::{close, open};

use aktor::*;
use deser::{Deserialize, Serialize};
use er::*;

#[cfg(not(target_family = "wasm"))]
pub type Database = Aktor<Store>;
#[cfg(target_family = "wasm")]
pub type Database = AktorWebWorker<Store>;

#[aktor(worker)]
pub struct Store {
    pub db: rusqlite::Connection,
    pub disk: disk::Disk,
}
impl AktorWebWorkerContract for Store {
    type Config = OpenConfig;
    type Start = AktorWebWorkerStart::TryOpened<DbInfo, OpenError>;
}

#[derive(Pak)]
pub struct OpenConfig {
    pub file: String,
}

#[derive(Pak)]
pub struct DbInfo {
    pub volume: Option<String>,
}

#[derive(Er, Pak, Serialize)]
pub enum OpenError {
    Busy,
    #[er(default)]
    Failed(AktorMsg),
}

#[derive(Pak, Er, PartialEq, Eq, Serialize, Deserialize)]
pub enum StorageError {
    Sql,
    Missing(String),
}
