use super::*;
use er::*;

type DbResult<T> = Result<T, QueryError>;

#[derive(Default)]
pub struct Db {
    pub rows: Vec<String>,
}

#[derive(Er, PartialEq, Eq)]
pub struct QueryError;

#[aktor]
pub async fn insert(db: &mut Db, row: String) -> usize {
    db.rows.push(row);

    db.rows.len() - 1
}

#[aktor(latest)]
pub async fn find(db: &Db, id: usize) -> Option<String> {
    db.rows.get(id).cloned()
}

#[aktor(latest)]
pub async fn fail(_db: &Db) -> Result<(), QueryError> {
    Err(QueryError)
}

#[aktor]
pub async fn aliased(db: &Db) -> DbResult<usize> {
    Ok(db.rows.len())
}

#[aktor]
async fn insert_and_find<T: Into<String> + Send + 'static>(db: &mut Db, row: T) -> Option<String> {
    let id = insert(&mut *db, row.into()).await;
    find(&*db, id).await
}

#[tokio::test]
async fn composed_task() -> ErTest {
    let task = tokio::spawn(async {
        let mut db = Db::default();
        insert_and_find(&mut db, "BingoManden").await
    });

    assert_eq!(task.await.er_test()?.as_deref(), Some("BingoManden"));

    Ok(())
}

#[tokio::test]
async fn typed() -> ErTest {
    let (db, app) = thread_actor(Db::default());

    let id: usize = insert(&db, "BingoManden".into()).await;
    let row: Option<String> = find(&db, id).await;

    assert_eq!(row.as_deref(), Some("BingoManden"));
    assert_eq!(fail(&db).await, Err(QueryError));

    let reply: Reply<DbResult<usize>> = aliased(&db).send().await;

    assert_eq!(reply.await, Ok(1));

    drop(db);

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    let (db, app) = thread_actor(Db {
        rows: vec!["BingoManden".into(), "BingoKvinde".into()],
    });

    struct Panel {
        search: find::Sender,
    }

    let (search, mut results) = find(&db, 0).latest();
    let panel = Panel { search };
    let (other, mut other_results) = fail(&db).latest();

    panel.search.send(0);
    panel.search.send(1);
    other.send();
    aliased(&db).await.er_test()?;

    panel.search.send(0);
    assert_eq!(
        results.next().await.flatten().as_deref(),
        Some("BingoManden")
    );
    assert_eq!(other_results.next().await, Some(Err(QueryError)));
    drop(panel);
    assert_eq!(results.next().await, None);
    drop(other);
    assert_eq!(other_results.next().await, None);

    app.close_now();
    assert!(!app.wait_until_closed().await.failed());

    Ok(())
}
