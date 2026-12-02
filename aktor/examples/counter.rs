use aktor::*;
use er::*;
use std::time::Duration;

#[aktor]
async fn add(count: &mut u32, amount: u32) -> u32 {
    *count += amount;

    *count
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ErMain {
    let aktor_setup = AktorNew {
        name: "counter".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || 0_u32),
        end: async |count: u32| {
            println!("final count: {count}");
        },
        hooks: AktorHooks {
            intervals: vec![],
            before_each: |_: &mut u32, operation: operation::Operation| {
                println!("starting {}", operation.name);
            },
            after_each: |count: &mut u32, operation: operation::Operation| {
                println!("finished {}, count: {count}", operation.name);
            },
        },
        capacity: 32,
    };

    let actors = aktor_start(AktorSetup {
        actors: aktor_setup,
        on_close: |_| println!("application cleanup finished"),
        grace: aktor::AktorGrace {
            duration: Duration::from_secs(5),
            stuck: AktorGroupStuck::KeepRunning,
        },
    });
    let (actors, _) = actors.await.er(())?;

    println!("reply: {}", add(&actors, 2).await);
    println!("reply: {}", add(&actors, 3).await);

    actors.close_now();
    actors.wait_until_closed().await.into_result().er(())?;

    Ok(())
}
