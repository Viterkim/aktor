use aktor::*;

struct History;

fn files() -> impl AktorDefinition<Aktor<u32>, Aktor<History>> {
    AktorNew {
        name: "files".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Ready(async |_: Aktor<History>| 0_u32),
        end: (),
    }
}

async fn forgotten(server: &AktorRunnerStarting) {
    drop(server.start(files(), ()).await);
}

async fn from_main(server: &AktorRunnerStarting, history: &Aktor<History>) {
    drop(server.start(files(), history).await);
}
