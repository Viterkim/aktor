use super::*;
use allocation_counter::{measure, opt_out};

const ACTORS: usize = 1_000;

async fn many<H>(start: impl AsyncFn() -> ErResult<H, CallErr>) -> ErResult<Vec<H>, CallErr> {
    let mut handles = Vec::new();
    opt_out(|| handles.reserve_exact(ACTORS));

    for _ in 0..ACTORS {
        handles.push(start().await?);
    }

    Ok(handles)
}

async fn aktors<H>(
    start: impl AsyncFn(&AktorApp) -> ErResult<H, CallErr>,
) -> ErResult<(Vec<H>, AktorApp), CallErr> {
    let app = aktor_app(AktorAppSetup {
        on_failure: Box::new(|(_, report)| eprintln!("{report}")),
        on_close: Box::new(|_| {}),
        grace: AktorLimit::For(Duration::from_secs(5)),
        process: AktorProcess::KeepRunning,
    });
    let actors = many(async || start(&app).await).await?;

    Ok((actors, app))
}

fn heap<T>(
    bench: &Bench,
    start: impl Future<Output = ErResult<T, CallErr>>,
) -> ErResult<(i64, T), CallErr> {
    let mut actors = None;
    let usage = measure(|| actors = Some(bench.local.block_on(&bench.runtime, start)));

    Ok((usage.bytes_current, actors.er(())??))
}

pub fn run(bench: &Bench) -> ErMain {
    let handwritten = many(async || {
        let (sender, receiver) = mpsc::channel(CAPACITY);
        tokio::spawn(serve(receiver));
        ask(&sender).await?;
        Ok(sender)
    });
    let (hand, _senders) = heap(bench, handwritten).er(())?;

    let task = aktors(async |app| {
        let actor = aktor_start(app, counter!("task", bench.task()))
            .await
            .er(())?;
        step(&actor, 1).await;
        Ok(actor)
    });
    let (task, (_tasks, task_app)) = heap(bench, task).er(())?;

    let local = aktors(async |app| {
        let kind = AktorKind::TokioLocal {
            executor: &bench.local,
        };
        let actor = aktor_start(app, counter!("local", kind)).await.er(())?;
        step(&actor, 1).await;
        Ok(actor)
    });
    let (local, (_locals, local_app)) = heap(bench, local).er(())?;

    let actify = many(async || {
        let actor = Handle::new(Counter(0));
        actor.add(1).await;
        Ok(actor)
    });
    let (actify, _handles) = heap(bench, actify).er(())?;

    let kameo = many(async || {
        let actor = Counter::spawn(Counter(0));
        actor.wait_for_startup().await;
        actor.ask(Add(1)).await.er(())?;
        Ok(actor)
    });
    let (kameo, _refs) = heap(bench, kameo).er(())?;

    let mut rows = [
        ("Handwritten task", hand),
        ("Aktor TokioTask", task),
        ("Aktor TokioLocal", local),
        ("Actify", actify),
        ("Kameo", kameo),
    ];
    rows.sort_by_key(|row| row.1);

    for (name, bytes) in rows {
        println!("{name:18} {:4.1} KB", bytes as f64 / ACTORS as f64 / 1000.0);
    }

    bench
        .local
        .block_on(&bench.runtime, task_app.close_now())
        .er(())?;
    bench
        .local
        .block_on(&bench.runtime, local_app.close_now())
        .er(())?;
    Ok(())
}
