use aktor::*;
use er::*;
use std::time::Duration;

#[derive(Default)]
pub struct Connection {
    pub rows: Vec<String>,
}

#[aktor]
pub fn insert(connection: &mut Connection, value: String) -> usize {
    connection.rows.push(value);

    connection.rows.len() - 1
}

#[aktor]
pub fn find(connection: &Connection, id: usize) -> Option<String> {
    connection.rows.get(id).cloned()
}

#[aktor]
pub fn count(connection: &Connection) -> usize {
    connection.rows.len()
}

async fn boot(app: &AktorMainStarting) -> Aktor<Connection> {
    let database = AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async || Connection::default()),
        end: (),
    };
    app.start(database, ()).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
        start: boot,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: Duration::from_secs(5),
        process: AktorProcess::KeepRunning,
    })
    .await
    .er(())?;

    let inserted = insert(&app, "BingoManden".to_owned()).push();
    let rows: usize = count(&app).await;

    let id: usize = inserted.await;
    let row: Option<String> = find(&app, id).await;

    assert_eq!(row.as_deref(), Some("BingoManden"));
    assert_eq!(rows, 1);

    app.close_now().await.er(())?;

    Ok(())
}
