use aktor::*;

fn missing_end() {
    let _actor = AktorNew {
        name: "counter".into(),
        kind: AktorKind::TokioThread(AktorStuck::Kill),
        start: AktorStart::Ready(async || 0_u32),
        hooks: AktorHooks::NONE,
        capacity: 32,
    };
}
