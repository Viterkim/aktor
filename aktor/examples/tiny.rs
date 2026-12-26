use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[derive(Er)]
struct AddNoteErr;
#[aktor]
fn add_note(db: &Connection, body: String) -> ErResult<(), AddNoteErr> {
    db.execute("INSERT INTO notes(body) VALUES (?1)", [body])
        .er(())?;
    Ok(())
}

#[derive(Er)]
struct CountErr;
#[aktor]
fn count(db: &Connection) -> ErResult<i64, CountErr> {
    db.query_row("SELECT count(*) FROM notes", [], |row| row.get(0))
        .er(())
}

#[derive(Er)]
struct StartDbErr;
async fn start_db() -> ErResult<Connection, StartDbErr> {
    let db = Connection::open_in_memory().er(())?;
    db.execute_batch("CREATE TABLE notes(body TEXT)").er(())?;

    Ok(db)
}

#[derive(Er)]
struct EndDbErr;
fn end_db(db: Connection) -> ErResult<(), EndDbErr> {
    if let Err((_db, error)) = db.close() {
        er_bail!(EndDbErr, error);
    }

    Ok(())
}

#[derive(Er)]
struct BootErr;
async fn boot(app: &AktorMainStarting) -> ErResult<Aktor<Connection>, BootErr> {
    let db = AktorNew {
        name: "db".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Leave,
        },
        start: AktorStart::Try(start_db),
        end: end_db,
    };
    app.start(db, ()).await.er(())
}

fn closed(closed: AktorClosed) {
    if let Err((_, report)) = closed {
        eprintln!("{report}");
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
        start: boot,
        grace: Duration::from_secs(2),
        process: AktorProcess::Exit,
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(closed),
    })
    .await
    .er(())?;

    let signal_app = app.clone();
    tokio::spawn(async move {
        signal_app.close_with(tokio::signal::ctrl_c().await);
    });

    app.close_with(play(&app).await).await.er(())?;
    Ok(())
}

struct Player(u32);

#[aktor]
fn next_frame(player: &mut Player) -> u32 {
    player.0 += 1;
    player.0
}

#[derive(Er)]
struct AppErr;
async fn play(db: &Aktor<Connection>) -> ErResult<(), AppErr> {
    let player = AktorNew {
        name: "player".into(),
        kind: AktorKind::TokioTask {
            stuck: AktorStuck::Cancel,
            runtime: tokio::runtime::Handle::current(),
        },
        start: AktorStart::Ready(async || Player(0)),
        end: (),
    };
    let player = aktor_runner(
        db,
        AktorRunnerSetup {
            start: async |runner| runner.start(player, ()).await,
            on_close: AktorOnClose::Tell(Box::new(closed)),
            grace: AktorGrace::LikeApp,
        },
    )
    .await
    .er(())?;

    let frame = next_frame(&player).await.er(())?;

    add_note(db, format!("frame {frame}")).await.er(())?;
    println!("notes: {}", count(db).await.er(())?);

    Ok(())
}
