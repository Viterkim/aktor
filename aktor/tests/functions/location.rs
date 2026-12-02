use super::*;
use er::*;

#[aktor]
async fn explode(_: &()) {
    panic!("broken query");
}

#[tokio::test]
async fn caller() -> ErTest {
    let (db, app) = thread_actor(());
    let expected = line!() + 1;
    drop(explode(&db).send().await);

    let report = app.wait_until_closed().await.to_string();

    assert!(report.contains(explode::NAME));
    assert!(report.contains(&format!(":{expected}:")), "{report}");

    Ok(())
}
