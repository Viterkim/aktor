use aktor::*;

fn share(runner: AktorRunner<Aktor<()>>) {
    let _copy = runner.clone();
}
