use aktor::*;

async fn boot(app: &AktorMainStarting) {
    let finite = AktorWorkNew {
        name: "finite".into(),
        kind: AktorKind::TokioThread(AktorStuck::Leave),
        work: async || (),
        job: AktorJob::DropAtStop,
    };
    drop(app.start(finite, ()).await);
}
