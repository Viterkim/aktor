use super::{StorageError, Store};
use aktor::*;

#[aktor(worker)]
pub fn read(store: &Store, key: String) -> Result<String, (StorageError, String)> {
    use er::*;
    use rusqlite::OptionalExtension;

    store
        .db
        .query_row(
            "SELECT value FROM preferences WHERE key = ?1",
            [&key],
            |row| row.get(0),
        )
        .optional()
        .er(StorageError::sql)?
        .er(|| StorageError::missing(key))
}
