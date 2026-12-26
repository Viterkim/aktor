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
    drop(explode(&db).push());

    let report = app.closed().await.unwrap_err().1;

    assert!(report.contains(explode::NAME), "{report}");
    assert!(report.contains(&format!(":{expected}:")), "{report}");

    Ok(())
}
