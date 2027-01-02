use aktor::*;

struct History;

async fn start(app: &AktorApp) {
    let files = AktorNew {
        name: "files".into(),
        kind: AktorKind::TokioThread,
        start: AktorStart::Ready(async |_: Aktor<History>| 0_u32),
        end: (),
    };
    drop(aktor_start(app, files).await);
}
