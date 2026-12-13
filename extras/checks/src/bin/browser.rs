use aktor_checks::{Result, browser};
use std::{env, path::PathBuf};

fn main() -> Result<()> {
    let root =
        PathBuf::from(env::args_os().nth(1).ok_or("usage: browser AKTOR_ROOT")?).canonicalize()?;

    browser::check(&root)
}
