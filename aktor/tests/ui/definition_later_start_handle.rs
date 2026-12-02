use aktor::*;
use std::convert::Infallible;

fn actors() -> impl AktorDefinition<
    (Aktor<u32>, Aktor<u32>),
    AktorBranch<Infallible, Infallible>,
    ((), ()),
    (),
    ((), ((), ())),
> {
    (
        AktorNew {
            name: "reader".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async |counter: Aktor<u32>| {
                drop(counter);
                0_u32
            }),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        AktorNew {
            name: "counter".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
    )
}
