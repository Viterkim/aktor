use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

#[derive(Er)]
struct DbErr;

#[aktor]
async fn add_note(db: &Connection, body: String) -> ErResult<(), DbErr> {
    db.execute("INSERT INTO notes(body) VALUES (?1)", [body])
        .er(())?;
    Ok(())
}

#[aktor]
async fn count(db: &Connection) -> ErResult<i64, DbErr> {
    db.query_row("SELECT count(*) FROM notes", [], |row| row.get(0))
        .er(())
}

async fn start_db() -> ErResult<Connection, DbErr> {
    let db = Connection::open("tiny.db").er(())?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS notes(body TEXT)")
        .er(())?;

    Ok(db)
}

fn end_db(db: Connection) -> ErResult<(), DbErr> {
    if let Err((_db, error)) = db.close() {
        er_bail!(DbErr, error);
    }

    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let (app, _) = aktor_start(AktorSetup {
        actors: AktorNew {
            name: "db".into(),
            kind: AktorKind::TokioThread(AktorStuck::Leave),
            start: AktorStart::Try(start_db),
            end: end_db,
        },
        grace: AktorGrace {
            duration: Duration::from_secs(2),
            process: AktorProcess::End,
        },
        on_close: |report| eprintln!("{report}"),
    })
    .await
    .er(())?;

    let signal_app = app.clone();
    tokio::spawn(async move {
        signal_app.close_with(tokio::signal::ctrl_c().await);
    });

    app.close_with(play(&app).await).await;
    Ok(())
}

struct Player(u32);

#[aktor]
async fn next_frame(player: &mut Player) -> u32 {
    player.0 += 1;
    player.0
}

#[derive(Er)]
struct AppErr;
async fn play(db: &Aktor<Connection>) -> ErResult<(), AppErr> {
    let (player, _) = aktor_run(
        db,
        AktorRunnerSetup {
            actors: AktorNew {
                name: "player".into(),
                kind: AktorKind::TokioTask {
                    stuck: AktorStuck::Kill,
                    runtime: tokio::runtime::Handle::current(),
                },
                start: AktorStart::Ready(async || Player(0)),
                end: (),
            },
            grace: Duration::from_secs(1),
            on_close: |report| {
                if report.failed() {
                    eprintln!("{report}");
                }
            },
        },
    )
    .await
    .er(())?;

    let Ok(frame) = next_frame(&player).await else {
        return Ok(());
    };

    add_note(db, format!("frame {frame}")).await.er(())?;
    println!("notes: {}", count(db).await.er(())?);

    Ok(())
}
