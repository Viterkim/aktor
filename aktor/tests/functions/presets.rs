use aktor::{aktor, testing::Preset};
use er::*;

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

#[tokio::test]
async fn independent() -> ErTest {
    let failing = Preset::new([load::handler(async |_| Err(rusqlite::Error::InvalidQuery))]);
    let ((first, second), actors) = super::start(async |app| {
        let first = app.start(successful(), ()).await;
        let second = app.start(failing, ()).await;

        (first, second)
    });

    let (updates, mut results) = load(&first, 7).latest();
    drop(updates);
    assert_eq!(results.next().await.er_test()?, Ok(Row(7)));
    let reply = load(&second, 7).push();
    drop(second);
    er_assert_err!(reply.await, rusqlite::Error::InvalidQuery);

    actors.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn assertion() -> ErTest {
    for latest in [false, true] {
        let preset = Preset::new([load::handler(async |_| {
            assert_eq!(1, 2, "preset assertion");
            Ok(Row(0))
        })]);
        let (mock, actors) = super::start(async |app| app.start(preset, ()).await);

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
            closed = actors.closed() => closed.unwrap_err().1,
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
    let (mock, app) = super::start(async |app| app.start(preset, ()).await);

    assert_eq!(first(&mock).await, 11);
    let (sender, mut results) = second::latest(&mock);
    sender.send();
    assert_eq!(results.next().await, Some(22));

    app.close_now().await.er_test()?;

    Ok(())
}

#[tokio::test]
async fn runner_preset() -> ErTest {
    use aktor::{AktorGrace, AktorRunnerSetup, aktor_runner};

    let (_, app) = super::start(async |_| {});
    let runner = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| runner.start(successful(), ()).await,
            on_close: aktor::AktorOnClose::ToApp,
            grace: AktorGrace::Own(std::time::Duration::from_secs(1)),
        },
    )
    .await
    .er_test()?;

    assert_eq!(load(&runner, 9).await.er_test()?, Ok(Row(9)));
    app.close_now().await.er_test()?;
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "HandlerErr::Missing")]
async fn missing_handler() {
    let (mock, app) = super::start(async |app| app.start(Preset::<Database>::new([]), ()).await);
    let _ = aktor::testing::drive(&app, load(&mock, 7)).await;
}
