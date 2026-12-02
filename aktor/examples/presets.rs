#[cfg(not(test))]
use aktor::{AktorHooks, AktorKind, AktorNew, AktorStuck};
use aktor::{AktorSetup, aktor, aktor_start};
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[cfg(not(test))]
type Database = aktor::Aktor<Connection>;
#[cfg(test)]
type Database = aktor::testing::Mock<Connection>;

struct App {
    database: aktor::AktorStarted<Database>,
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
async fn insert(database: &Connection, name: String) -> rusqlite::Result<i64> {
    database.execute("INSERT INTO user (name) VALUES (?)", [name])?;
    Ok(database.last_insert_rowid())
}

#[aktor]
async fn load(database: &Connection, id: i64) -> rusqlite::Result<String> {
    database.query_row("SELECT name FROM user WHERE rowid = ?", [id], |row| {
        row.get(0)
    })
}

#[cfg(not(test))]
#[tokio::main]
async fn main() -> ErMain {
    let started = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "sqlite".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: aktor::AktorStart::Try(async || open()),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 32,
        },
        on_close: |_| {},
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: aktor::AktorGroupStuck::KeepRunning,
        },
    });
    let (started, _) = started.await.er(())?;

    let app = App {
        database: started.clone(),
    };

    println!("{}", app.add_user("Katten".into()).await.er(())?);
    started.close_now();
    started.wait_until_closed().await.into_result().er(())?;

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
        let (started, _) = aktor_start(AktorSetup {
            actors: Preset::new([
                insert::handler(async |_| Ok(7)),
                load::handler(async |_| Err(rusqlite::Error::InvalidQuery)),
            ]),
            on_close: |_| {},
            grace: aktor::AktorGrace {
                duration: Duration::from_secs(5),
                stuck: aktor::AktorGroupStuck::KeepRunning,
            },
        })
        .await
        .er_test()?;

        let app = App {
            database: started.clone(),
        };

        let result = drive(&started, app.add_user("Katten".into())).await;
        er_assert_err!(result, AddUserErr::Load);
        started.close_now();
        started.wait_until_closed().await.into_result().er_test()?;

        Ok(())
    }
}
