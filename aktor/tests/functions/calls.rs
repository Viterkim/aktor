use super::*;
use aktor::aktor_block_on;
use core::time::Duration;
use er::*;
use std::sync::{Arc, Weak};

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

#[aktor]
pub async fn find(db: &Db, id: usize) -> Option<String> {
    db.rows.get(id).cloned()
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
    let positions = aktor_block_on(async { [third.await, second.await, first.await] });
    assert_eq!(positions, [2, 1, 0]);

    aktor_block_on(app.close_now()).er_test()?;
    Ok(())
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
                        runtime: tokio::runtime::Handle::current(),
                    },
                    start: AktorStart::Ready(async || Db::default()),
                    end: (),
                },
                (),
            )
            .await
        },
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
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
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn stuck_runner() -> ErTest {
    #[aktor]
    async fn block(_: &Db, entered: tokio::sync::oneshot::Sender<()>) {
        entered.send(()).unwrap();
        aktor_stopping().stopped().await;
    }

    let grace = Duration::from_millis(50);
    let app = aktor_app(AktorAppSetup {
        grace: AktorLimit::For(grace),
        process: AktorProcess::KeepRunning,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
    });
    let runner = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                runner
                    .start(
                        AktorNew {
                            name: "db".into(),
                            kind: AktorKind::TokioThread,
                            start: AktorStart::Ready(async || Db::default()),
                            end: (),
                        },
                        (),
                    )
                    .await
            },
            on_close: AktorOnClose::ToApp,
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

    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
async fn unused_argument() {
    #[aktor]
    async fn hold(_: &Db, _permit: Arc<()>, permit: Weak<()>) -> Result<bool, QueryError> {
        tokio::task::yield_now().await;
        Ok(permit.upgrade().is_some())
    }

    let permit = Arc::new(());
    let weak = Arc::downgrade(&permit);
    assert_eq!(hold(&Db::default(), permit, weak).await, Ok(true));
}
