use aktor::*;
use std::io::Error;

fn database() -> impl AktorDefinition<Aktor<Result<u32, Error>>, Error> {
    AktorNew {
        name: "database".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Try(async || {
            Err::<u32, _>((Error::other("open failed"), "open failed".into()))
        }),
        end: (),
        hooks: AktorHooks::NONE,
        capacity: 32,
    }
}
