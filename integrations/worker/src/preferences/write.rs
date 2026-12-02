use super::StorageError;
use aktor::*;
use er::*;
use rusqlite::Connection;

#[aktor(latest)]
pub async fn write(
    db: &mut Connection,
    key: String,
    value: String,
) -> Result<String, (StorageError, String)> {
    db.execute(
        "INSERT INTO preferences(key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        [&key, &value],
    )
    .er(StorageError::sql)?;

    super::read::read(db, key).await
}
