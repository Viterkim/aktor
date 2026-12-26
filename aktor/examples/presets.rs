#[cfg(not(test))]
use aktor::{AktorKind, AktorMainStarting, AktorNew, AktorStart, AktorStuck};
use aktor::{AktorMain, AktorMainSetup, AktorProcess, aktor, aktor_main};
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[cfg(not(test))]
type Database = aktor::Aktor<Connection>;
#[cfg(test)]
type Database = aktor::testing::Mock<Connection>;

struct App {
    database: AktorMain<Database>,
}
#[derive(Er)]
enum AddUserErr {
    Insert,
    Load,
}

impl App {
    async fn add_user(&self, name: String) -> ErResult<String, AddUserErr> {
        let id = insert(&self.database, name).await.er(AddUserErr::insert)?;
        load(&self.database, id).await.er(AddUserErr::load)
    }
}

#[aktor]
fn insert(database: &Connection, name: String) -> rusqlite::Result<i64> {
    database.execute("INSERT INTO user (name) VALUES (?)", [name])?;
    Ok(database.last_insert_rowid())
}

#[aktor]
fn load(database: &Connection, id: i64) -> rusqlite::Result<String> {
    database.query_row("SELECT name FROM user WHERE rowid = ?", [id], |row| {
        row.get(0)
    })
}

#[cfg(not(test))]
#[derive(Er)]
struct BootErr;
#[cfg(not(test))]
async fn boot(app: &AktorMainStarting) -> ErResult<Database, BootErr> {
    let sqlite = AktorNew {
        name: "sqlite".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Try(async || open()),
        end: (),
    };
    app.start(sqlite, ()).await.er(())
}

#[cfg(not(test))]
#[tokio::main]
async fn main() -> ErMain {
    let database = aktor_main(AktorMainSetup {
        start: boot,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                eprintln!("{report}")
            }
        }),
        grace: Duration::from_secs(5),
        process: AktorProcess::Exit,
    })
    .await
    .er(())?;

    let app = App { database };
    let added = app.add_user("Katten".into()).await;
    if let Ok(name) = &added {
        println!("{name}");
    }

    app.database.close_with(added).await.er(())?;

    Ok(())
}

#[cfg(not(test))]
#[derive(Er)]
struct OpenErr {
    step: &'static str,
}

#[cfg(not(test))]
fn open() -> Result<Connection, (OpenErr, String)> {
    let connection = Connection::open_in_memory().er("open")?;
    connection
        .execute_batch("CREATE TABLE user (name TEXT)")
        .er("create table")?;

    Ok(connection)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aktor::testing::{Preset, drive};

    #[tokio::test]
    async fn load_failure() -> ErTest {
        let handlers = Preset::new([
            insert::handler(async |_| Ok(7)),
            load::handler(async |_| Err(rusqlite::Error::InvalidQuery)),
        ]);
        let database = aktor_main(AktorMainSetup {
            start: async |app| app.start(handlers, ()).await,
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        })
        .await
        .er_test()?;
        let app = App { database };

        let result = drive(&app.database, app.add_user("Katten".into())).await;
        er_assert_err!(result, AddUserErr::Load);
        app.database.close_now().await.er_test()?;

        Ok(())
    }
}
