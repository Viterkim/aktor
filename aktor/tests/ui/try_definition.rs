use aktor::*;
use std::io::Error;

fn database() -> impl AktorDefinition<Aktor<u32>> {
    AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread {
            stuck: AktorStuck::Cancel,
        },
        start: AktorStart::Try(async || Ok::<_, Error>(31_u32)),
        end: (),
    }
}
