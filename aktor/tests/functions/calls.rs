use super::*;
use aktor::executor::block_on;
use core::time::Duration;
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

#[test]
fn push_order() -> ErTest {
    let (db, app) = thread_actor(Db::default());
    let staged = insert(&db, "c".into()).into_future();
    let first = insert(&db, "a".into()).push();
    let second = insert(&db, "b".into()).push();
    drop(db);

    let third = staged.push();
    let positions = block_on(async { [third.await, second.await, first.await] });
    assert_eq!(positions, [2, 1, 0]);

    block_on(app.close_now()).into_result().er_test()
}

#[tokio::test]
async fn burst_after_idle() -> ErTest {
    let grace = Duration::from_millis(100);
    let app = aktor_main(AktorMainSetup {
        start: async |app| {
            app.start(
                AktorNew {
                    name: "db".into(),
                    kind: AktorKind::TokioTask {
                        stuck: AktorStuck::Kill,
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || Db::default()),
                    end: (),
                },
                (),
            )
            .await
        },
        grace: AktorGrace {
            duration: grace,
            process: AktorProcess::KeepRunning,
        },
        on_close: |_| {},
    })
    .await
    .er_test()?;

    tokio::time::sleep(grace * 2).await;
    for _ in 0..100 {
        drop(insert(&*app, String::new()).push());
    }

    let position =
        tokio::time::timeout(Duration::from_secs(2), insert(&*app, String::new())).await?;
    assert_eq!(position, 100);
    app.close_now().await.into_result().er_test()
}

#[tokio::test]
async fn stuck_runner() -> ErTest {
    #[aktor]
    async fn block(_: &Db, entered: tokio::sync::oneshot::Sender<()>) {
        entered.send(()).unwrap();
        aktor_stopping().stopped().await;
    }

    let (_, app) = start(async |_| {});
    let grace = Duration::from_millis(50);
    let runner = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                runner
                    .start(
                        AktorNew {
                            name: "db".into(),
                            kind: AktorKind::TokioThread(AktorStuck::Kill),
                            start: AktorStart::Ready(async || Db::default()),
                            end: (),
                        },
                        (),
                    )
                    .await
            },
            grace,
            on_close: |_| {},
        },
    )
    .await
    .er_test()?;

    let (entered, busy) = tokio::sync::oneshot::channel();
    let blocked = block(&runner, entered).push();
    busy.await?;

    let queued = insert(&runner, String::new()).push();
    for _ in 0..64 {
        drop(insert(&runner, String::new()).push());
    }

    tokio::time::sleep(grace * 2).await;
    drop(insert(&runner, String::new()).push());

    let answer = tokio::time::timeout(Duration::from_secs(2), queued).await?;
    assert_eq!(answer, Err(AktorRunnerEnded));
    assert_eq!(blocked.await, Err(AktorRunnerEnded));

    app.close_now().await.into_result().er_test()
}

#[tokio::test]
async fn typed() -> ErTest {
    let (db, app) = thread_actor(Db::default());

    let id: usize = insert(&db, "BingoManden".into()).await;
    let row: Option<String> = find(&db, id).await;

    assert_eq!(row.as_deref(), Some("BingoManden"));
    assert_eq!(fail(&db).await, Err(QueryError));

    let reply: AktorReply<DbResult<usize>> = aliased(&db).push();

    assert_eq!(reply.await, Ok(1));

    drop(db);

    app.close_now().await.into_result().er_test()?;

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

    app.close_now().await.into_result().er_test()?;

    Ok(())
}
