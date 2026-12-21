use aktor_checks::{
    Result,
    browser::{Browser, executable},
    server::Server,
};
use std::{env, path::PathBuf};

fn main() -> Result<()> {
    let root = PathBuf::from(env::args_os().nth(1).ok_or("usage: threads AKTOR_ROOT")?)
        .canonicalize()?
        .join("integrations/threads/web");
    let server = Server::isolated(&root, &root)?;
    let mut browser = Browser::start(&executable()?)?;
    browser.navigate(&server.url())?;

    let result = browser.evaluate(r#"
        (async () => {
            const program = window.threadProgram;
            const actor = await import(program);
            await actor.default();

            const run = async () => {
                const result = await actor.check(program);
                await actor.failures();
                await actor.controls();
                await actor.teardown_probe();
                await actor.bootstrap(new URL('/slow.js', location.href).href);

                const audio = await window.checkAudio();
                return result + '. ' + audio;
            };

            return Promise.race([
                run(),
                new Promise((_, reject) => setTimeout(() => reject(new Error('shared actor timed out')), 30000)),
            ]);
        })()
    "#).map_err(|error| format!("{error}\nworker errors: {:?}", browser.errors))?;

    if !browser.errors.is_empty() {
        return Err(format!("shared worker errors: {:?}", browser.errors).into());
    }

    println!("Chromium: {}", deser_json::to_string(&result)?);
    Ok(())
}
