use super::{DbInfo, OpenConfig, OpenError, Store, disk::Disk};
use aktor::AktorOpened;
use er::*;
use rusqlite::{Connection, OptionalExtension};

pub async fn open(config: OpenConfig) -> ErResult<AktorOpened<Store, DbInfo>, OpenError> {
    let disk = Disk::open().await?;

    match open_db(&config.file) {
        Ok((db, ready)) => Ok(AktorOpened {
            state: Store { db, disk },
            opened: ready,
        }),
        Err(error) => er_bail!(error, [disk.pause()]),
    }
}

fn open_db(file: &str) -> ErResult<(Connection, DbInfo), OpenError> {
    let db = Connection::open(file).er("open the file")?;

    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS preferences(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    )
    .er("create the table")?;

    let volume = db
        .query_row(
            "SELECT value FROM preferences WHERE key = 'volume'",
            [],
            |row| row.get(0),
        )
        .optional()
        .er("read the volume")?;

    Ok((db, DbInfo { volume }))
}

#[derive(Er)]
pub struct CloseErr;
pub fn close(store: Store) -> ErResult<(), CloseErr> {
    let closed = store
        .db
        .close()
        .er_val::<rusqlite::Error>(|(_, error)| error);

    er_all!((), [closed, store.disk.pause()]).map(drop)
}
