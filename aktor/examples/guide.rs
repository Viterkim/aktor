use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

pub struct Counter(pub u32);

#[aktor]
pub fn add(counter: &mut Counter, by: u32) -> u32 {
    counter.0 += by;
    counter.0
}

#[aktor]
pub fn clear(counter: &mut Counter) {
    counter.0 = 0;
}

pub struct Main;

#[aktor(role = Main)]
pub fn main_count(counter: &Counter) -> u32 {
    counter.0
}

async fn counters(counter: &Aktor<Counter>) {
    assert_eq!(add(counter, 2).await, 2);

    let reply = add(counter, 3).push();

    let mut local = Counter(0);
    assert_eq!(add(&mut local, 2).await, 2);
    assert_eq!(reply.await, 5);

    clear(counter).await;

    let mut reply = add(counter, 3).push();
    let n = match tokio::time::timeout(Duration::from_millis(20), &mut reply).await {
        Ok(n) => n,
        Err(_) => reply.await,
    };
    assert_eq!(n, 3);
}

#[derive(Er)]
pub struct OpenErr;
async fn open() -> Result<Connection, (OpenErr, String)> {
    Ok(Connection::open_in_memory().er(())?)
}

#[derive(Er)]
pub struct CloseErr;
fn close(database: Connection) -> Result<(), (CloseErr, String)> {
    if let Err((_, error)) = database.close() {
        er_bail!(CloseErr, error);
    }

    Ok(())
}

#[aktor]
pub fn sqlite_version(database: &Connection) -> rusqlite::Result<String> {
    database.query_row("SELECT sqlite_version()", [], |row| row.get(0))
}

struct Actors {
    counter: Aktor<Counter>,
    main_counter: Aktor<Counter, Main>,
    sqlite: Aktor<Connection>,
}

#[derive(Er)]
struct BootErr(&'static str);
async fn boot(app: &AktorApp) -> ErResult<Actors, BootErr> {
    let counter = AktorNew {
        name: "counter".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async || Counter(0)),
        end: (),
    }
    .hooks(AktorHooks {
        after_each: Some(Box::new(|counter: &mut Counter, operation| {
            println!("{} left it at {}", operation.name, counter.0);
        })),
        ..AktorHooks::NONE
    });
    let counter = aktor_start(app, counter).await.er("counter")?;

    let main_counter = AktorRole {
        role: Main,
        actor: AktorNew {
            name: "main counter".into(),
            kind: AktorKind::TokioThread,
            start: AktorStart::Ready(async || Counter(6)),
            end: (),
        },
    };
    let main_counter = aktor_start(app, main_counter).await.er("main counter")?;

    let sqlite = AktorNew {
        name: "sqlite".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Try(open),
        end: close,
    };
    let sqlite = aktor_start(app, sqlite).await.er("sqlite")?;

    Ok(Actors {
        counter,
        main_counter,
        sqlite,
    })
}

#[tokio::main(flavor = "current_thread")]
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

    let signal_app = app.clone();
    tokio::spawn(async move {
        signal_app.close_with(tokio::signal::ctrl_c().await);
    });

    aktor_run(app, run).await.er(())?;
    Ok(())
}

#[derive(Er)]
struct RunErr;
async fn run(app: &AktorApp) -> ErResult<(), RunErr> {
    let actors = boot(app).await.er(())?;

    counters(&actors.counter).await;
    assert_eq!(main_count(&actors.main_counter).await, 6);

    println!("sqlite {}", sqlite_version(&actors.sqlite).await.er(())?);
    Ok(())
}
