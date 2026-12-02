use super::StorageError;
use aktor::*;
use er::*;
use rusqlite::{Connection, OptionalExtension};

#[aktor(latest)]
pub async fn read(db: &Connection, key: String) -> Result<String, (StorageError, String)> {
    db.query_row(
        "SELECT value FROM preferences WHERE key = ?1",
        [&key],
        |row| row.get(0),
    )
    .optional()
    .er(StorageError::sql)?
    .er(|| StorageError::missing(key))
}
