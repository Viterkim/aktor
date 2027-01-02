use super::test_app;
use aktor::{
    AktorApp, AktorOnClose, AktorRunnerSetup, aktor, aktor_block_on, aktor_runner, aktor_start,
    testing::{Mock, Preset},
};
use er::*;
use std::time::Duration;

struct Database {
    connection: rusqlite::Connection,
}

#[derive(Debug, PartialEq)]
struct Row(u32);

#[aktor]
fn load(db: &Database, id: u32) -> rusqlite::Result<Row> {
    db.connection
        .query_row("SELECT ?1", [id], |row| row.get(0))
        .map(Row)
}

fn successful() -> Preset<Database> {
    Preset::new([load::handler(async |id| Ok(Row(id)))])
}

fn start(preset: Preset<Database>) -> (Mock<Database>, AktorApp) {
    let app = test_app(Duration::from_secs(5));
    let mock = aktor_block_on(aktor_start(&app, preset)).unwrap();
    (mock, app)
}

#[tokio::test]
async fn independent() -> ErTest {
    let failing = Preset::new([load::handler(async |_| Err(rusqlite::Error::InvalidQuery))]);
    let app = test_app(Duration::from_secs(5));
    let first = aktor_start(&app, successful()).await.er_test()?;
    let second = aktor_start(&app, failing).await.er_test()?;

    let (updates, mut results) = load(&first, 7).latest();
    drop(updates);
    assert_eq!(results.next().await.er_test()?, Ok(Row(7)));
    let reply = load(&second, 7).push();
    drop(second);
    er_assert_err!(reply.await, rusqlite::Error::InvalidQuery);

    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn assertion() -> ErTest {
    for latest in [false, true] {
        let preset = Preset::new([load::handler(async |_| {
            assert_eq!(1, 2, "preset assertion");
            Ok(Row(0))
        })]);
        let (mock, app) = start(preset);

        let reply = async {
            if latest {
                let (_updates, mut results) = load(&mock, 7).latest();
                results.next().await
            } else {
                Some(load(&mock, 7).await)
            }
        };
        tokio::pin!(reply);
        let report = tokio::select! {
            _ = &mut reply => panic!("lost preset call answered"),
            closed = app.closed() => closed.unwrap_err().1,
        };
        assert!(futures_util::FutureExt::now_or_never(&mut reply).is_none());
        assert!(report.contains("preset assertion"), "{report}");
    }

    Ok(())
}

#[tokio::test]
async fn shared_wire_name() -> ErTest {
    #[aktor(name = "lookup")]
    async fn first(_: &Database) -> u8 {
        1
    }

    #[aktor(name = "lookup")]
    async fn second(_: &Database) -> u8 {
        2
    }

    let preset = Preset::new([first::handler(async || 11), second::handler(async || 22)]);
    let (mock, app) = start(preset);

    assert_eq!(first(&mock).await, 11);
    let (sender, mut results) = second::latest(&mock);
    sender.send();
    assert_eq!(results.next().await, Some(22));

    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn runner_preset() -> ErTest {
    let app = test_app(Duration::from_secs(5));
    let runner = aktor_runner(AktorRunnerSetup::InApp {
        app: &app,
        on_close: AktorOnClose::ToApp,
    });
    let runner = aktor_start(runner, successful()).await.er_test()?;

    assert_eq!(load(&runner, 9).await.er_test()?, Ok(Row(9)));
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "HandlerErr::Missing")]
async fn missing_handler() {
    let (mock, app) = start(Preset::new([]));
    let _ = aktor::testing::drive(&app, load(&mock, 7)).await;
}
