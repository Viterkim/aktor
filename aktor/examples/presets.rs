#[cfg(not(test))]
use aktor::{AktorApp, AktorKind, AktorNew, AktorStart, aktor_run};
use aktor::{AktorAppSetup, AktorLimit, AktorProcess, aktor, aktor_app, aktor_start};
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[cfg(not(test))]
type Database = aktor::Aktor<Connection>;
#[cfg(test)]
type Database = aktor::testing::Mock<Connection>;

struct Users {
    database: Database,
}

#[derive(Er)]
enum AddUserErr {
    Insert,
    Load,
}
impl Users {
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
struct RunErr;
#[cfg(not(test))]
async fn run(app: &AktorApp) -> ErResult<(), RunErr> {
    let sqlite = AktorNew {
        name: "sqlite".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(open),
        end: (),
    };
    let users = Users {
        database: aktor_start(app, sqlite).await.er(())?,
    };

    println!("{}", users.add_user("Katten".into()).await.er(())?);
    Ok(())
}

#[cfg(not(test))]
#[tokio::main]
async fn main() -> ErMain {
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|closed| {
            if let Err((_, report)) = closed {
                eprintln!("{report}")
            }
        }),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::Exit,
    });

    aktor_run(app, run).await.er(())?;
    Ok(())
}

#[cfg(not(test))]
#[derive(Er)]
struct OpenErr {
    step: &'static str,
}

#[cfg(not(test))]
async fn open() -> Result<Connection, (OpenErr, String)> {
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
        let app = aktor_app(AktorAppSetup {
            on_failure: Box::new(|(_, report)| eprintln!("{report}")),
            on_close: Box::new(|_| {}),
            grace: AktorLimit::For(Duration::from_secs(5)),
            process: AktorProcess::KeepRunning,
        });
        let users = Users {
            database: aktor_start(&app, handlers).await.er_test()?,
        };

        let result = drive(&app, users.add_user("Katten".into())).await;
        er_assert_err!(result, AddUserErr::Load);
        app.close_now().await.er_test()?;

        Ok(())
    }
}
