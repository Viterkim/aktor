use super::{StorageError, Store};
use aktor::*;

#[aktor(worker)]
pub async fn write(
    store: &mut Store,
    key: String,
    value: String,
) -> Result<String, (StorageError, String)> {
    use er::*;

    store
        .db
        .execute(
            "INSERT INTO preferences(key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [&key, &value],
        )
        .er(StorageError::sql)?;

    super::read::read(store, key).await
}
