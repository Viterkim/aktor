use super::{Connection, StorageError};
use aktor::*;

#[aktor(worker, latest)]
pub async fn write(
    db: &mut Connection,
    key: String,
    value: String,
) -> Result<String, (StorageError, String)> {
    use er::*;

    db.execute(
        "INSERT INTO preferences(key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        [&key, &value],
    )
    .er(StorageError::sql)?;

    super::read::read(db, key).await
}
