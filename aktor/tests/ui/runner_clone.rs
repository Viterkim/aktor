use aktor::*;

fn share(runner: AktorRunnerOf<()>) {
    let _copy = runner.clone();
}
