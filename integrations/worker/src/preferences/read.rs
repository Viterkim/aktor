use super::{Connection, StorageError};
use aktor::*;

#[aktor(worker, latest)]
pub async fn read(db: &Connection, key: String) -> Result<String, (StorageError, String)> {
    use er::*;
    use rusqlite::OptionalExtension;

    db.query_row(
        "SELECT value FROM preferences WHERE key = ?1",
        [&key],
        |row| row.get(0),
    )
    .optional()
    .er(StorageError::sql)?
    .er(|| StorageError::missing(key))
}
