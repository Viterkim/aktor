use super::*;
use er::*;
use rusqlite::Connection;

mod queries {
    use super::*;

    #[aktor]
    pub fn insert(db: &Connection, name: String) -> rusqlite::Result<i64> {
        db.execute("INSERT INTO users(name) VALUES (?1)", [name])?;

        Ok(db.last_insert_rowid())
    }

    #[aktor]
    pub fn name(db: &Connection, id: i64) -> rusqlite::Result<String> {
        db.query_row("SELECT name FROM users WHERE id = ?1", [id], |row| {
            row.get(0)
        })
    }
}

fn open() -> rusqlite::Result<Connection> {
    let db = Connection::open_in_memory()?;

    db.execute("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT)", [])?;

    Ok(db)
}

#[aktor]
async fn transaction(db: &mut Connection, name: String) -> rusqlite::Result<String> {
    let tx = db.transaction()?;
    let id = queries::insert(&tx, name).await?;
    let name = queries::name(&tx, id).await?;

    tx.commit()?;

    Ok(name)
}

#[tokio::test]
async fn nested_calls() -> ErTest {
    let (db, app) = thread_actor(open().er_test()?);

    transaction(&db, "actor".into()).await.er_test()?;
    assert_eq!(queries::name(&db, 1).await.er_test()?, "actor");

    app.close_now().await.er_test()?;

    Ok(())
}
