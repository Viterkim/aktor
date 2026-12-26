use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

pub mod adopt;
pub mod get;
pub mod post;
pub mod schema;
pub mod update;

pub type Result<T> = rusqlite::Result<T>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatId(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerId(pub i64);

#[derive(Debug, PartialEq, Eq)]
pub struct Cat {
    pub id: CatId,
    pub name: String,
    pub owner: Option<OwnerId>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Owner {
    pub id: OwnerId,
    pub name: String,
}

#[derive(Er)]
pub struct OpenErr;
fn open_database() -> std::result::Result<Connection, (OpenErr, String)> {
    Ok(Connection::open_in_memory().er(())?)
}

#[derive(Er)]
pub struct CloseErr;
fn close_database(db: Connection) -> std::result::Result<(), (CloseErr, String)> {
    match db.close() {
        Ok(()) => Ok(()),
        Err((db, err)) => {
            drop(db);
            er_bail!(CloseErr, err)
        }
    }
}

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorMainStarting) -> ErResult<Aktor<Connection>, BootErr> {
    let database = AktorNew {
        name: "sqlite".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Try(async || open_database()),
        end: close_database,
    };
    app.start(database, ()).await.er(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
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

    let signal_app = app.clone();
    tokio::spawn(async move {
        signal_app.close_with(tokio::signal::ctrl_c().await);
    });

    app.close_with(run(&app).await).await.er(())?;
    Ok(())
}

#[derive(Er)]
struct RunErr;
async fn run(database: &Aktor<Connection>) -> ErResult<(), RunErr> {
    schema::create(database).await.er(())?;

    let bingo = post::cats::create(database, "Bingo").await.er(())?;
    let paws = post::cats::create(database, String::from("Paws"))
        .await
        .er(())?;

    update::cats::rename(database, paws, "Mittens")
        .await
        .er(())?;

    let owner = adopt::household(database, "BingoManden", vec![bingo, paws])
        .await
        .er(())?;

    let cat = get::cats::by_id(database, bingo).await.er(())?;
    let household = get::owners::by_id(database, owner).await.er(())?;

    println!("{} lives with {}", cat.name, household.name);
    assert_eq!(
        get::cats::by_owner(database, owner).await.er(())?,
        [bingo, paws]
    );
    assert_eq!(
        get::owners::by_name(database, "BingoManden").await.er(())?,
        owner
    );

    assert!(matches!(
        adopt::household(database, "Haandboldfuglen", vec![bingo, CatId(-1)]).await,
        Err(rusqlite::Error::QueryReturnedNoRows)
    ));
    assert_eq!(get::owners::count(database).await.er(())?, 1);
    assert_eq!(
        get::cats::by_id(database, bingo).await.er(())?.owner,
        Some(owner)
    );

    Ok(())
}
