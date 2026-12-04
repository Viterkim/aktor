use aktor::*;
use std::convert::Infallible;

type Clock = local::clock::Tokio;
type Handle<S> = local::Handle<S, (), Clock>;

fn require_definition<D, Path>(definition: D)
where
    D: local::AktorDefinition<
            (Aktor<u32>, Handle<()>),
            AktorBranch<Infallible, Infallible>,
            AktorGroup,
            (),
            ((), ()),
            Path,
        >,
{
    drop(definition);
}

fn actors(kind: AktorKind::TokioLocal<'_>) {
    require_definition((
        AktorNew {
            name: "counter".into(),
            kind: AktorKind::TokioThread(AktorStuck::Kill),
            start: AktorStart::Ready(async || 0_u32),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
        AktorNew {
            name: "reader".into(),
            kind,
            start: AktorStart::Ready(async |missing: Handle<u64>| drop(missing)),
            end: (),
            hooks: AktorHooks::NONE,
            capacity: 1,
        },
    ));
}
