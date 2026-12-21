use aktor::*;
use er::*;
use std::time::Duration;

#[aktor]
async fn add(count: &mut u32, amount: u32) -> u32 {
    *count += amount;

    *count
}

async fn boot(app: &AktorMainStarting) -> Aktor<u32> {
    let counter = AktorNew {
        name: "counter".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || 0_u32),
        end: async |count: u32| {
            println!("final count: {count}");
        },
    }
    .hooks(AktorHooks {
        intervals: vec![],
        before_each: |_: &mut u32, operation: AktorOperation| {
            println!("starting {}", operation.name);
        },
        after_each: |count: &mut u32, operation: AktorOperation| {
            println!("finished {}, count: {count}", operation.name);
        },
    });

    app.start(counter, ()).await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let app = aktor_main(AktorMainSetup {
        start: boot,
        on_close: |_| println!("application cleanup finished"),
        grace: AktorGrace {
            duration: Duration::from_secs(5),
            process: AktorProcess::KeepRunning,
        },
    })
    .await
    .er(())?;

    println!("reply: {}", add(&app, 2).await);
    println!("reply: {}", add(&app, 3).await);

    app.close_now().await.into_result().er(())?;

    Ok(())
}
