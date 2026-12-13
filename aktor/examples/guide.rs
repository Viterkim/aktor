use aktor::*;
use er::*;
use rusqlite::Connection;
use std::time::Duration;

pub struct Counter(pub u32);

#[aktor]
pub async fn add(counter: &mut Counter, by: u32) -> u32 {
    counter.0 += by;

    counter.0
}

#[aktor]
pub async fn clear(counter: &mut Counter) {
    counter.0 = 0;
}

pub struct Main;

#[aktor(role = Main)]
pub async fn main_count(counter: &Counter) -> u32 {
    counter.0
}

async fn counters(counter: &Aktor<Counter>) {
    let n = add(counter, 2).await;
    assert_eq!(n, 2);

    let reply = add(counter, 3).send().await;

    // do something else

    let n: u32 = reply.await;
    assert_eq!(n, 5);

    clear(counter).cast().await;

    let reply = add(counter, 3).send().await;
    let n: u32 = reply.await;
    assert_eq!(n, 3);

    let mut reply = add(counter, 3).send().await;
    let n = match reply.timeout(Duration::from_millis(20)).await {
        Ok(n) => n,
        Err(_) => reply.await,
    };
    assert_eq!(n, 6);

    let mut local = Counter(0);
    let n: u32 = add(&mut local, 2).await;
    assert_eq!(n, 2);
}

async fn roles(main: &Aktor<Counter, Main>) {
    let n = main_count(main).await;
    assert_eq!(n, 6);
}

#[derive(Er)]
pub struct OpenErr;
fn open() -> Result<Connection, (OpenErr, String)> {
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
pub async fn sqlite_version(database: &Connection) -> rusqlite::Result<String> {
    database.query_row("SELECT sqlite_version()", [], |row| row.get(0))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let (app, _) = aktor_start(AktorSetup {
        actors: (
            AktorNew {
                name: "counter".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Ready(async || Counter(0)),
                end: (),
            },
            aktor::AktorRole {
                role: Main,
                actor: AktorNew {
                    name: "main counter".into(),
                    kind: AktorKind::TokioThread(AktorStuck::Kill),
                    start: AktorStart::Ready(async || Counter(6)),
                    end: (),
                },
            },
            AktorNew {
                name: "sqlite".into(),
                kind: AktorKind::TokioThread(AktorStuck::Kill),
                start: AktorStart::Try(async || open()),
                end: close,
            },
        ),
        on_close: |report| eprintln!("{report}"),
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::End,
        },
    })
    .await
    .er(())?;

    let signal_app = app.clone();
    tokio::spawn(async move {
        signal_app.close_with(tokio::signal::ctrl_c().await);
    });

    counters(&app.0).await;
    roles(&app.1).await;

    let result = sqlite_version(&app.2)
        .await
        .map(|version| println!("sqlite {version}"));

    app.close_with(result).await;
    Ok(())
}
