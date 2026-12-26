use aktor_checks::{
    Result,
    browser::{Browser, executable},
    server::Server,
};
use er::*;
use std::{env, path::PathBuf};

fn check() -> Result<()> {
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

            let step;
            const next = (name, ...args) => {
                step = name;
                console.log(`threads page: ${name}`);
                return actor[name](...args);
            };
            const run = async () => {
                const result = await next('check', program);
                await next('bootstrap', new URL('/slow.js', location.href).href);
                await next('failures');
                await next('controls');
                await next('runners');
                await next('tasks');

                step = 'audio';
                const audio = await window.checkAudio();
                return result + '. ' + audio;
            };

            return Promise.race([
                run(),
                new Promise((_, reject) => setTimeout(() => reject(new Error(`the threads page timed out in ${step}`)), 300000)),
            ]);
        })()
    "#)?;
    browser.wait_for_late_errors()?;

    println!("Chromium: {}", deser_json::to_string(&result)?);
    Ok(())
}

fn main() -> ErMain {
    check().er(())?;
    Ok(())
}
