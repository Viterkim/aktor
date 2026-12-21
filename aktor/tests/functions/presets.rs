use aktor::{aktor, testing::Preset};
use er::*;
use std::convert::Infallible;

struct Database {
    connection: rusqlite::Connection,
}

#[derive(Debug, PartialEq)]
struct Row(u32);

#[aktor(latest)]
async fn load(db: &Database, id: u32) -> rusqlite::Result<Row> {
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
    let ((first, second), actors) = super::start(async |app| -> Result<_, (Infallible, String)> {
        let first = app.start(successful(), ()).await;
        let second = app.start(failing, ()).await;

        Ok((first, second))
    });

    let (updates, mut results) = load(&first, 7).latest();
    drop(updates);
    assert_eq!(results.next().await.er_test()?, Ok(Row(7)));
    let reply = load(&second, 7).push();
    drop(second);
    er_assert_err!(reply.await, rusqlite::Error::InvalidQuery);
    load(&first, 7).await.er_test()?;
    actors.close_now().await.into_result().er_test()?;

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
            report = actors.wait_until_closed() => report,
        };
        assert!(futures_util::FutureExt::now_or_never(&mut reply).is_none());
        assert!(report.to_string().contains("preset assertion"));
    }

    Ok(())
}

#[tokio::test]
async fn detached() -> ErTest {
    let preset = Preset::new([load::handler(async |_| {
        assert_eq!(1, 2, "detached assertion");
        Ok(Row(0))
    })]);
    let (mock, actors) = super::start(async |app| app.start(preset, ()).await);

    drop(load(&mock, 7).push());

    let report = actors.close_now().await;
    assert!(
        report.to_string().contains("detached assertion"),
        "{report}"
    );

    Ok(())
}

#[tokio::test]
async fn shared_wire_name() -> ErTest {
    #[aktor(name = "lookup", latest)]
    async fn first(_: &Database) -> u8 {
        1
    }

    #[aktor(name = "lookup", latest)]
    async fn second(_: &Database) -> u8 {
        2
    }

    let preset = Preset::new([first::handler(async || 11), second::handler(async || 22)]);
    let (mock, app) = super::start(async |app| app.start(preset, ()).await);

    assert_eq!(first(&mock).await, 11);
    let (sender, mut results) = second::latest(&mock);
    sender.send();
    assert_eq!(results.next().await, Some(22));

    app.close_now().await.into_result().er_test()?;

    Ok(())
}

#[tokio::test]
async fn runner_preset() -> ErTest {
    use aktor::{AktorRunnerSetup, aktor_runner};

    let (_, app) = super::start(async |_| {});
    let runner = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| runner.start(successful(), ()).await,
            on_close: |_| {},
            grace: std::time::Duration::from_secs(1),
        },
    )
    .await
    .er_test()?;

    assert_eq!(load(&runner, 9).await.er_test()?, Ok(Row(9)));
    app.close_now().await.into_result().er_test()?;
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "MissingHandler")]
async fn missing_handler() {
    let (mock, app) = super::start(async |app| app.start(Preset::<Database>::new([]), ()).await);
    let _ = aktor::testing::drive(&app, load(&mock, 7)).await;
}
